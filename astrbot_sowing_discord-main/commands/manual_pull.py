"""Command handler for /来坨史 [tag] (alias /搬史) and ambient pull delivery."""

from __future__ import annotations

import logging
import random
from dataclasses import dataclass, replace
from typing import Any, Optional, Sequence

try:
    from ..ambient.air_reader import AirReader
    from ..models.meme import MemeItem
    from ..pipeline.commentary import CommentaryGenerator
    from ..pipeline.dedup import Deduplicator
    from ..pipeline.filter import MemeFilter
    from ..sinks.astrbot_sink import AstrBotSink, DeliveryResult
    from ..sources.base import BaseSource
    from ..sources.hub_source import HubSource
    from ..storage.db import SowingDB
except ImportError:
    from ambient.air_reader import AirReader
    from models.meme import MemeItem
    from pipeline.commentary import CommentaryGenerator
    from pipeline.dedup import Deduplicator
    from pipeline.filter import MemeFilter
    from sinks.astrbot_sink import AstrBotSink, DeliveryResult
    from sources.base import BaseSource
    from sources.hub_source import HubSource
    from storage.db import SowingDB

logger = logging.getLogger(__name__)


@dataclass
class PullResult:
    ok: bool
    message: str = ""
    item: Optional[MemeItem] = None
    delivery: Optional[DeliveryResult] = None
    commentary: Optional[str] = None


class ManualPullHandler:
    """Selects an unsent, filtered meme from local cache (or replenishes via /random) and delivers it."""

    def __init__(
        self,
        db: SowingDB,
        dedup: Deduplicator,
        meme_filter: MemeFilter,
        sink: AstrBotSink,
        commentary: CommentaryGenerator,
        sources: Sequence[BaseSource],
        *,
        default_group_settings: Optional[dict[str, Any]] = None,
        air_reader: Optional[AirReader] = None,
        pick_mode: str = "random",
        pick_pool_size: int = 200,
        pick_per_source: int = 12,
        rng: Optional[random.Random] = None,
    ):
        self.db = db
        self.dedup = dedup
        self.meme_filter = meme_filter
        self.sink = sink
        self.commentary = commentary
        self.sources = list(sources)
        self.default_group_settings = dict(default_group_settings or {})
        self.air_reader = air_reader
        self.pick_mode = "score" if str(pick_mode).strip().lower() == "score" else "random"
        self.pick_pool_size = max(1, int(pick_pool_size))
        self.pick_per_source = max(1, int(pick_per_source))
        self._rng = rng or random.Random()

    @staticmethod
    def _source_key(item: MemeItem) -> str:
        """Group key so every content source gets an equal say in the random draw."""
        return (item.hub_id or item.source_type or "unknown").strip()

    def _pick(self, filtered: list[MemeItem]) -> Optional[MemeItem]:
        """Choose one candidate: uniform random across sources, then random within."""
        if not filtered:
            return None
        if self.pick_mode == "score" or len(filtered) == 1:
            return filtered[0]

        # 1) 先按来源分组，各来源等权随机挑一个源，避免条目多的源垄断
        groups: dict[str, list[MemeItem]] = {}
        for item in filtered:
            groups.setdefault(self._source_key(item), []).append(item)
        pool = filtered if len(groups) == 1 else groups[self._rng.choice(list(groups))]
        if len(pool) == 1:
            return pool[0]

        # 2) 源内按 score 做平滑加权随机（score 高的略占优，但每条都有机会）
        weights = [max(0.0, float(getattr(item, "score", 0.0) or 0.0)) + 1.0 for item in pool]
        picked = self._rng.choices(pool, weights=weights, k=1)
        return picked[0] if picked else None

    def _select_candidate(
        self,
        group_umo: str,
        settings: dict[str, Any],
        tag: Optional[str] = None,
    ) -> Optional[MemeItem]:
        max_nsfw = int(settings.get("max_nsfw", 1))
        blocked_tags = settings.get("blocked_tags") or []

        if self.pick_mode == "random":
            # 随机模式：候选窗口内打散，并限制单源占比，保证多源都能进入抽签池
            candidates = self.db.get_unsent_candidates(
                group_umo,
                max_nsfw=max_nsfw,
                limit=self.pick_pool_size,
                per_source_limit=self.pick_per_source,
            )
        else:
            candidates = self.db.get_unsent_candidates(
                group_umo, max_nsfw=max_nsfw, limit=80
            )
        candidates = self.dedup.filter_unsent_for_group(group_umo, candidates)
        filtered = self.meme_filter.filter_items(
            candidates,
            max_nsfw=max_nsfw,
            blocked_tags=blocked_tags,
            required_tag=tag,
        )
        return self._pick(filtered)

    async def _replenish(
        self, settings: dict[str, Any], tag: Optional[str] = None
    ) -> int:
        max_nsfw = int(settings.get("max_nsfw", 1))
        blocked_tags = list(settings.get("blocked_tags") or [])
        added = 0
        for src in self.sources:
            if not src.enabled:
                continue
            if isinstance(src, HubSource):
                fetched = await src.fetch_random(
                    limit=20,
                    tags=[tag] if tag else None,
                    exclude_tags=blocked_tags or None,
                    max_nsfw=max_nsfw,
                )
                added += len(fetched)
                if not fetched:
                    res = await src.sync()
                    added += len(res.new_items)
            else:
                res = await src.sync()
                added += len(res.new_items)
        return added

    async def pull_and_deliver(
        self,
        group_umo: str,
        *,
        tag: Optional[str] = None,
        trigger_type: str = "manual",
    ) -> PullResult:
        settings = self.db.get_group_settings(
            group_umo, defaults=self.default_group_settings
        )
        if not settings.get("enabled", True):
            return PullResult(ok=False, message="本群已关闭搬史功能，可使用 /史库 开关 开 重新启用。")

        clean_tag = tag.strip() if tag and tag.strip() else None
        item = self._select_candidate(group_umo, settings, tag=clean_tag)
        if item is None:
            await self._replenish(settings, tag=clean_tag)
            item = self._select_candidate(group_umo, settings, tag=clean_tag)

        if item is None:
            hint = f"（标签：{clean_tag}）" if clean_tag else ""
            return PullResult(
                ok=False,
                message=f"史库暂时掏空了{hint}，稍后再试，或使用 /投稿 / 前往 https://banshi.ankaanka.org 投喂新史吧~",
            )

        comment = await self.commentary.generate(
            item,
            probability=float(settings.get("llm_comment_prob", 0.3)),
            umo=group_umo,
        )
        delivery = await self.sink.deliver(item, group_umo, commentary=comment)

        degraded = False
        if not delivery.ok:
            # 图片失效（常见 404）时先救文字：至少别让整条白抽一次
            fallback = await self._deliver_text_only(item, group_umo, commentary=comment)
            if fallback is not None and fallback.ok:
                delivery = fallback
                degraded = True
            else:
                # 彻底发不出去：拉黑这条，避免以后反复抽到同一颗雷
                self.db.mark_bad(
                    item.uid,
                    source_id=item.hub_id or "",
                    reason=str(delivery.error or "delivery_failed"),
                )
                return PullResult(
                    ok=False,
                    message=(
                        f"发送失败：{delivery.error or '未知错误'}"
                        "（这条已标记坏条目，以后不会再抽到）"
                    ),
                    item=item,
                    delivery=delivery,
                    commentary=comment,
                )

        self.dedup.mark_sent(
            group_umo=group_umo,
            item=item,
            bot_msg_id=delivery.bot_msg_id,
            trigger_type=trigger_type,
        )
        if self.air_reader is not None:
            self.air_reader.record_bot_message(group_umo, is_meme=True)

        return PullResult(
            ok=True,
            message="图片挂了，已改发纯文字版~" if degraded else "",
            item=item,
            delivery=delivery,
            commentary=comment,
        )

    async def _deliver_text_only(
        self,
        item: MemeItem,
        group_umo: str,
        *,
        commentary: Optional[str] = None,
    ) -> Optional[DeliveryResult]:
        """Retry delivery with text blocks only; None when the item has no text at all."""
        text_blocks = [b for b in item.blocks if b.type == "text" and b.text]
        if not text_blocks:
            return None
        text_item = replace(item, blocks=text_blocks)
        try:
            return await self.sink.deliver(text_item, group_umo, commentary=commentary)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("Text-only fallback failed for %s: %s", item.uid, exc)
            return DeliveryResult(ok=False, error=str(exc))
