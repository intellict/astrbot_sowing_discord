"""AstrBot Star entry point for astrbot_sowing_discord v2."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import hashlib
import json
import math
import time
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

try:
    from .astrbot_compat import (
        ASTRBOT_AVAILABLE,
        AstrBotConfig,
        AstrMessageEvent,
        Context,
        PLUGIN_NAME,
        Star,
        astr_logger,
        build_onebot_get_msg_fn,
        consume_cached_migration_report,
        extract_command_tail,
        extract_event_umo,
        extract_onebot_notice,
        extract_quoted_msg_id,
        extract_sender_id,
        extract_submission_parts,
        extract_submission_parts_async,
        filter,
        is_bot_admin,
        is_group_or_bot_admin,
        pre_migrate_disk_config_if_needed,
        resolve_astrbot_temp_dirs,
        resolve_plugin_data_dir,
        resolve_session_umo,
        save_plugin_config,
        stop_event_propagation,
    )
    from .ambient.air_reader import AirReader
    from .commands.admin import AdminHandler
    from .commands.manual_pull import ManualPullHandler
    from .commands.report import ReportHandler
    from .commands.submit import SubmitHandler
    from .feedback.collector import FeedbackCollector
    from .migration import MigrationReport, migrate_v1_to_v2
    from .pipeline.commentary import CommentaryGenerator
    from .pipeline.dedup import Deduplicator
    from .pipeline.filter import MemeFilter
    from .sinks.astrbot_sink import AstrBotSink
    from .sinks.media_cache import MediaCache
    from .sources.base import BaseSource
    from .sources.hub_source import HubSource, extract_media_urls_from_item
    from .sources.local_onebot_source import LocalOneBotSource
    from .sources.rss_source import RssSource
    from .storage.db import SowingDB
except ImportError:
    from astrbot_compat import (
        ASTRBOT_AVAILABLE,
        AstrBotConfig,
        AstrMessageEvent,
        Context,
        PLUGIN_NAME,
        Star,
        astr_logger,
        build_onebot_get_msg_fn,
        consume_cached_migration_report,
        extract_command_tail,
        extract_event_umo,
        extract_onebot_notice,
        extract_quoted_msg_id,
        extract_sender_id,
        extract_submission_parts,
        extract_submission_parts_async,
        filter,
        is_bot_admin,
        is_group_or_bot_admin,
        pre_migrate_disk_config_if_needed,
        resolve_astrbot_temp_dirs,
        resolve_plugin_data_dir,
        resolve_session_umo,
        save_plugin_config,
        stop_event_propagation,
    )
    from ambient.air_reader import AirReader
    from commands.admin import AdminHandler
    from commands.manual_pull import ManualPullHandler
    from commands.report import ReportHandler
    from commands.submit import SubmitHandler
    from feedback.collector import FeedbackCollector
    from migration import MigrationReport, migrate_v1_to_v2
    from pipeline.commentary import CommentaryGenerator
    from pipeline.dedup import Deduplicator
    from pipeline.filter import MemeFilter
    from sinks.astrbot_sink import AstrBotSink
    from sinks.media_cache import MediaCache
    from sources.base import BaseSource
    from sources.hub_source import HubSource, extract_media_urls_from_item
    from sources.local_onebot_source import LocalOneBotSource
    from sources.rss_source import RssSource
    from storage.db import SowingDB

# When imported by AstrBot PluginManager, pre-migrate any legacy v1 config JSON on disk
# before AstrBotConfig.__init__ strips unknown `banshi_*` keys against _conf_schema.json.
if ASTRBOT_AVAILABLE:
    pre_migrate_disk_config_if_needed(plugin_name=PLUGIN_NAME)


def _parse_extra_hub_entry(entry: Any, idx: int) -> Optional[dict[str, Any]]:
    if isinstance(entry, dict):
        url = str(entry.get("url", "")).strip()
        if not url:
            return None
        return {
            "id": str(entry.get("id") or f"custom-hub-{idx}"),
            "url": url,
            "enabled": bool(entry.get("enabled", True)),
            "user_token": str(entry.get("user_token", "") or ""),
            "tags": list(entry.get("tags") or []),
            "exclude_tags": list(entry.get("exclude_tags") or []),
            "max_nsfw": int(entry.get("max_nsfw", 1)),
        }
    if isinstance(entry, str):
        raw = entry.strip()
        if not raw:
            return None
        if raw.startswith("{"):
            try:
                return _parse_extra_hub_entry(json.loads(raw), idx)
            except json.JSONDecodeError:
                return None
        return {
            "id": f"custom-hub-{idx}",
            "url": raw,
            "enabled": True,
            "user_token": "",
            "tags": [],
            "exclude_tags": [],
            "max_nsfw": 1,
        }
    return None


def _is_bot_admin(event: Any, context: Any = None) -> bool:
    """Return True strictly if sender is an AstrBot bot administrator."""
    return is_bot_admin(event, context=context)


def _is_group_or_bot_admin(event: Any, context: Any = None) -> bool:
    """Return True if sender is an AstrBot bot admin OR verified group owner/admin."""
    return is_group_or_bot_admin(event, context=context)


class CommandRateLimiter:
    """Lightweight bounded LRU in-memory per-user & per-group cooldown tracker."""

    def __init__(
        self,
        *,
        user_cooldown_sec: float = 10.0,
        group_cooldown_sec: float = 5.0,
        max_entries: int = 2048,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.user_cooldown_sec = max(0.0, float(user_cooldown_sec))
        self.group_cooldown_sec = max(0.0, float(group_cooldown_sec))
        self.max_entries = max(64, int(max_entries))
        self._clock = clock
        self._user_last: OrderedDict[tuple[str, str], float] = OrderedDict()
        self._group_last: OrderedDict[tuple[str, str], float] = OrderedDict()

    def _prune(self, store: OrderedDict[tuple[str, str], float], now: float, ttl: float) -> None:
        if len(store) <= self.max_entries:
            return
        cutoff = now - max(ttl, 60.0)
        stale = [k for k, ts in store.items() if ts < cutoff]
        for k in stale:
            store.pop(k, None)
        while len(store) > self.max_entries:
            store.popitem(last=False)

    def check_and_record(
        self,
        command: str,
        *,
        group_umo: str = "",
        user_id: str = "",
        bypass: bool = False,
    ) -> float:
        """
        Check cooldowns and record invocation if allowed.

        Returns remaining wait seconds (> 0.0 if rate-limited, 0.0 if allowed).
        """
        if bypass:
            return 0.0
        now = self._clock()
        rem_user = 0.0
        rem_group = 0.0

        if user_id and self.user_cooldown_sec > 0:
            ukey = (command, user_id)
            last_u = self._user_last.get(ukey)
            if last_u is not None:
                rem_user = max(0.0, self.user_cooldown_sec - (now - last_u))

        if group_umo and self.group_cooldown_sec > 0:
            gkey = (command, group_umo)
            last_g = self._group_last.get(gkey)
            if last_g is not None:
                rem_group = max(0.0, self.group_cooldown_sec - (now - last_g))

        remaining = max(rem_user, rem_group)
        if remaining > 0.0:
            return remaining

        if user_id and self.user_cooldown_sec > 0:
            ukey = (command, user_id)
            self._user_last[ukey] = now
            self._user_last.move_to_end(ukey)
            self._prune(self._user_last, now, self.user_cooldown_sec)
        if group_umo and self.group_cooldown_sec > 0:
            gkey = (command, group_umo)
            self._group_last[gkey] = now
            self._group_last.move_to_end(gkey)
            self._prune(self._group_last, now, self.group_cooldown_sec)
        return 0.0


def _extract_quoted_msg_id(event: Any) -> str:
    """Best-effort extraction of quoted/replied message ID from an AstrBot event."""
    return extract_quoted_msg_id(event)


def _extract_submission_parts(event: Any) -> dict[str, Any]:
    """Extract text, images, videos, and chat_nodes from an AstrBot message event."""
    return extract_submission_parts(event, command_names=("投稿",))


class SowingDiscordPlugin(Star):
    """AstrBot v2 plugin implementing Source -> Pipeline -> Sink & 5-state AirReader."""

    def __init__(
        self,
        context: Context = None,
        config: Optional[dict[str, Any]] = None,
        *,
        data_dir: Optional[str | Path] = None,
        start_background_tasks: bool = True,
    ):
        super().__init__(context, config)
        self.data_dir = resolve_plugin_data_dir(
            PLUGIN_NAME, explicit_data_dir=data_dir
        )

        # 0. 保留原始 AstrBotConfig 句柄，供 WebUI 面板写回配置使用
        self._config_obj: Any = config

        # 1. Detect & migrate legacy v1 config if present (either in-memory or pre-migrated on disk)
        raw_cfg = dict(config or {})
        pre_report = consume_cached_migration_report(config, PLUGIN_NAME)
        migrated_cfg, report = migrate_v1_to_v2(raw_cfg, self.data_dir)
        self.config: dict[str, Any] = migrated_cfg
        if report.migrated:
            self.migration_report: MigrationReport = report
            astr_logger.info(report.summary)
            save_plugin_config(config, migrated_cfg)
        elif isinstance(pre_report, MigrationReport) and pre_report.migrated:
            self.migration_report = pre_report
            astr_logger.info(pre_report.summary)
        else:
            self.migration_report = report

        # 2. Storage & Cache (allow admin-configured Hub base URLs as trusted origins for LAN/self-hosted Hubs)
        self.db = SowingDB(self.data_dir / "sowing_v2.db")
        self.trusted_origins: tuple[str, ...] = self._collect_trusted_hub_origins()
        cache_max_bytes = int(self.config.get("media_cache_max_mb", 200)) * 1024 * 1024
        self.media_cache = MediaCache(
            self.data_dir / "media_cache",
            max_bytes=cache_max_bytes,
            trusted_origins=self.trusted_origins,
        )

        # 3. Default group settings
        self.default_group_settings: dict[str, Any] = {
            "enabled": True,
            "ambient_enabled": bool(self.config.get("ambient_enabled", True)),
            "quiet_hours": str(self.config.get("quiet_hours", "01:00-08:00")),
            "cooldown_sec": int(self.config.get("cooldown_sec", 5400)),
            "max_nsfw": int(self.config.get("default_max_nsfw", 1)),
            "blocked_tags": list(self.config.get("default_blocked_tags") or []),
            "llm_comment_prob": float(self.config.get("llm_comment_prob", 0.3)),
        }

        # 4. Sources (Official Hub + Extra Federated Hubs + RSS + Local OneBot)
        self.sources: list[BaseSource] = []
        self.hub_sources: dict[str, HubSource] = {}
        self.local_onebot_source: Optional[LocalOneBotSource] = None
        self.rss_labels: dict[str, str] = {}
        self._init_sources()

        # 5. Pipeline, Sink, Ambient AirReader, Feedback
        self.dedup = Deduplicator(self.db)
        self.meme_filter = MemeFilter()
        self.commentary = CommentaryGenerator(
            context=context,
            timeout_sec=float(self.config.get("llm_timeout_sec", 5.0)),
        )
        self.sink = AstrBotSink(
            context=context,
            media_cache=self.media_cache,
            qq_native_forward=bool(self.config.get("qq_native_forward", False)),
            trusted_origins=self.trusted_origins,
        )
        self.air_reader = AirReader(
            default_quiet_hours=self.default_group_settings["quiet_hours"],
            default_cooldown_sec=self.default_group_settings["cooldown_sec"],
            active_chat_threshold_5m=int(self.config.get("active_chat_threshold_5m", 6)),
            lull_min_sec=int(self.config.get("lull_min_sec", 900)),
            lull_max_sec=int(self.config.get("lull_max_sec", 2700)),
            dead_group_sec=int(self.config.get("dead_group_sec", 86400)),
        )
        self.feedback_collector = FeedbackCollector(self.db)

        # 6. Command handlers
        self.manual_pull_handler = ManualPullHandler(
            db=self.db,
            dedup=self.dedup,
            meme_filter=self.meme_filter,
            sink=self.sink,
            commentary=self.commentary,
            sources=self.sources,
            default_group_settings=self.default_group_settings,
            air_reader=self.air_reader,
            pick_mode=str(self.config.get("pick_mode", "random") or "random"),
            pick_pool_size=int(self.config.get("pick_pool_size", 200)),
            pick_per_source=int(self.config.get("pick_per_source", 12)),
        )
        primary_hub = self._get_submit_hub()
        allowed_local_dirs = [
            *resolve_astrbot_temp_dirs(),
            *(self.config.get("submit_allowed_local_dirs") or []),
        ]
        self.submit_handler: Optional[SubmitHandler] = (
            SubmitHandler(
                primary_hub,
                allowed_local_dirs=allowed_local_dirs,
                trusted_origins=self.trusted_origins,
            )
            if primary_hub is not None
            else None
        )
        self.report_handler = ReportHandler(self.feedback_collector, self.hub_sources)
        self.admin_handler = AdminHandler(
            db=self.db,
            air_reader=self.air_reader,
            sources=self.sources,
            default_group_settings=self.default_group_settings,
            migration_report=self.migration_report,
        )
        self.pull_rate_limiter = CommandRateLimiter(
            user_cooldown_sec=float(self.config.get("manual_pull_user_cooldown_sec", 10.0)),
            group_cooldown_sec=float(self.config.get("manual_pull_group_cooldown_sec", 5.0)),
        )
        self.submit_rate_limiter = CommandRateLimiter(
            user_cooldown_sec=float(self.config.get("submit_user_cooldown_sec", 10.0)),
            group_cooldown_sec=float(self.config.get("submit_group_cooldown_sec", 5.0)),
        )

        # 7. Background asyncio tasks (started in __init__ if a loop is active, or in initialize())
        self._should_start_bg_tasks = bool(start_background_tasks)
        self._sync_wake = asyncio.Event()
        self._bg_tasks: list[asyncio.Task[Any]] = []

        # 8. WebUI 插件面板接口（AstrBot >= 4.24.2 才支持，旧版自动跳过）
        self._register_web_api()
        if self._should_start_bg_tasks:
            self._maybe_start_background_tasks()

    async def initialize(self) -> None:
        """AstrBot lifecycle hook (v3.4 ~ v4.x+): ensure background tasks are running."""
        if self._should_start_bg_tasks:
            self._maybe_start_background_tasks()

    def _collect_trusted_hub_origins(self) -> tuple[str, ...]:
        """Collect exact admin-configured Hub base URLs for LAN/self-hosted media fetches."""
        origins: list[str] = []
        if bool(self.config.get("official_hub_enabled", True)):
            official_url = str(
                self.config.get("official_hub_url", "https://banshi-api.ankaanka.org")
            ).strip()
            if official_url:
                origins.append(official_url)
        for idx, raw_hub in enumerate(self.config.get("extra_hubs") or [], start=1):
            parsed = _parse_extra_hub_entry(raw_hub, idx)
            if parsed and parsed.get("url"):
                origins.append(parsed["url"])
        return tuple(dict.fromkeys(origins))

    def _init_sources(self) -> None:
        if bool(self.config.get("official_hub_enabled", True)):
            official_url = str(
                self.config.get("official_hub_url", "https://banshi-api.ankaanka.org")
            ).strip()
            if official_url:
                official = HubSource(
                    source_id="hub:official-main",
                    base_url=official_url,
                    db=self.db,
                    hub_id="official-main",
                    enabled=True,
                    user_token=str(self.config.get("user_token", "") or ""),
                    max_nsfw=int(self.config.get("default_max_nsfw", 1)),
                    media_cache=self.media_cache,
                )
                self.sources.append(official)
                self.hub_sources[official.hub_id] = official

        for idx, raw_hub in enumerate(self.config.get("extra_hubs") or [], start=1):
            parsed = _parse_extra_hub_entry(raw_hub, idx)
            if not parsed:
                continue
            hub = HubSource(
                source_id=f"hub:{parsed['id']}",
                base_url=parsed["url"],
                db=self.db,
                hub_id=parsed["id"],
                enabled=parsed["enabled"],
                user_token=parsed["user_token"],
                tags=parsed["tags"],
                exclude_tags=parsed["exclude_tags"],
                max_nsfw=parsed["max_nsfw"],
                media_cache=self.media_cache,
            )
            self.sources.append(hub)
            self.hub_sources[hub.hub_id] = hub

        seen_rss: set[str] = set()
        for raw_rss in self.config.get("rss_sources") or []:
            if isinstance(raw_rss, dict):
                url = str(raw_rss.get("url", "")).strip()
                label = str(raw_rss.get("name") or raw_rss.get("id") or "").strip()
                tags = list(raw_rss.get("tags") or ["RSS"])
            else:
                url = str(raw_rss or "").strip()
                label = ""
                tags = ["RSS"]
            if not url:
                continue
            # 源身份由 URL 推导（不再用「第几个」），删掉别的源也不会错位
            sid = self._rss_source_id(url)
            if sid in seen_rss:
                continue
            seen_rss.add(sid)
            self.rss_labels[sid] = label or self._default_rss_label(url)
            self.sources.append(
                RssSource(
                    source_id=sid,
                    feed_url=url,
                    db=self.db,
                    default_tags=tags,
                    trusted_origins=self.trusted_origins,
                )
            )

        local_groups = [str(g).strip() for g in (self.config.get("local_onebot_groups") or []) if str(g).strip()]
        if local_groups:
            self.local_onebot_source = LocalOneBotSource(
                db=self.db,
                source_groups=local_groups,
                emoji_threshold=int(self.config.get("local_emoji_threshold", 3)),
            )
            self.sources.append(self.local_onebot_source)

    @staticmethod
    def _rss_source_id(url: str) -> str:
        """Stable per-feed id derived from the URL, so reordering config never shuffles data."""
        return "rss:" + hashlib.sha1(url.strip().lower().encode("utf-8")).hexdigest()[:12]

    @staticmethod
    def _default_rss_label(url: str) -> str:
        """Human-friendly fallback label: host + path, e.g. rsshub.app/telegram/xxx."""
        try:
            parts = urlsplit(url)
        except Exception:
            return url
        label = f"{parts.netloc}{parts.path}".rstrip("/") or url
        return label if len(label) <= 48 else label[:45] + "..."

    def _source_label(self, source_id: str) -> str:
        if source_id in self.rss_labels:
            return self.rss_labels[source_id]
        if source_id.startswith("hub:"):
            return source_id.removeprefix("hub:")
        if source_id.startswith("local:"):
            return "本地事件源"
        return source_id

    def sync_interval_sec(self) -> int:
        """Current background sync interval (panel editable, clamped to a sane floor)."""
        try:
            raw = int(self.config.get("sync_interval_sec", 300))
        except (TypeError, ValueError):
            raw = 300
        return max(60, raw)

    def set_sync_interval(self, seconds: int) -> bool:
        """Persist a new sync interval into the plugin config and wake the sync loop."""
        seconds = max(60, min(86400, int(seconds)))
        cfg = dict(self.config)
        cfg["sync_interval_sec"] = seconds
        ok = save_plugin_config(self._config_obj, cfg)
        self.config = cfg
        try:
            self._sync_wake.set()
        except Exception:
            pass
        return bool(ok)

    def _get_submit_hub(self) -> Optional[HubSource]:
        target_id = str(self.config.get("submit_hub_id", "official-main") or "official-main")
        if target_id in self.hub_sources:
            return self.hub_sources[target_id]
        for hub in self.hub_sources.values():
            if hub.enabled:
                return hub
        return None

    def _maybe_start_background_tasks(self) -> None:
        if any(not t.done() for t in self._bg_tasks):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._bg_tasks = [
            loop.create_task(self._sync_loop(), name="sowing_v2_sync"),
            loop.create_task(self._ambient_loop(), name="sowing_v2_ambient"),
            loop.create_task(self._feedback_loop(), name="sowing_v2_feedback"),
        ]

    async def sync_all_sources(self) -> list[Any]:
        results = []
        for src in self.sources:
            if not src.enabled:
                continue
            results.append(await src.sync())
        return results

    async def run_ambient_tick(self) -> list[str]:
        """Evaluate all target groups with AirReader and deliver to LULL_READY groups."""
        delivered_groups: list[str] = []
        raw_targets = [
            str(g).strip() for g in (self.config.get("target_groups") or []) if str(g).strip()
        ]
        target_groups = list(
            dict.fromkeys(
                resolve_session_umo(g, context=self.context) for g in raw_targets if g
            )
        )
        for group_umo in target_groups:
            cfg = self.db.get_group_settings(group_umo, defaults=self.default_group_settings)
            if not cfg.get("enabled", True) or not cfg.get("ambient_enabled", True):
                continue
            air = self.air_reader.evaluate(
                group_umo,
                quiet_hours=cfg["quiet_hours"],
                cooldown_sec=int(cfg["cooldown_sec"]),
            )
            if not air.can_send:
                continue
            res = await self.manual_pull_handler.pull_and_deliver(
                group_umo, trigger_type="ambient"
            )
            if res.ok:
                delivered_groups.append(group_umo)
        return delivered_groups

    async def _sync_loop(self) -> None:
        while True:
            try:
                await self.sync_all_sources()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                astr_logger.warning("Background sync error: %s", exc)
            # 间隔每轮重读：面板改完立刻生效，无需重启
            try:
                await asyncio.wait_for(self._sync_wake.wait(), timeout=self.sync_interval_sec())
            except asyncio.TimeoutError:
                pass
            finally:
                self._sync_wake.clear()

    async def _ambient_loop(self) -> None:
        interval = max(15, int(self.config.get("ambient_check_interval_sec", 60)))
        while True:
            try:
                await self.run_ambient_tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                astr_logger.warning("Ambient tick error: %s", exc)
            await asyncio.sleep(interval)

    async def _feedback_loop(self) -> None:
        interval = max(30, int(self.config.get("feedback_flush_interval_sec", 120)))
        while True:
            await asyncio.sleep(interval)
            try:
                await self.feedback_collector.flush(self.hub_sources)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                astr_logger.warning("Feedback flush error: %s", exc)

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------
    @filter.command("来坨史", alias={"搬史"})
    async def cmd_manual_pull(self, event: AstrMessageEvent, tag: str = ""):
        group_umo = extract_event_umo(event)
        user_id = extract_sender_id(event)
        is_admin = _is_bot_admin(event, self.context)
        resolved_tag = extract_command_tail(
            event, ("来坨史", "搬史"), fallback_arg=tag
        )
        wait_sec = self.pull_rate_limiter.check_and_record(
            "manual_pull", group_umo=group_umo, user_id=user_id, bypass=is_admin
        )
        if wait_sec > 0.0:
            yield event.plain_result(f"手速太快啦，请 {math.ceil(wait_sec)} 秒后再来坨史~")
            stop_event_propagation(event)
            return
        res = await self.manual_pull_handler.pull_and_deliver(
            group_umo, tag=resolved_tag, trigger_type="manual"
        )
        if not res.ok and res.message:
            yield event.plain_result(res.message)
        stop_event_propagation(event)

    @filter.command("投稿")
    async def cmd_submit(self, event: AstrMessageEvent, tags_or_note: str = ""):
        if self.submit_handler is None:
            yield event.plain_result("当前未启用任何 Hub，无法使用 /投稿。")
            stop_event_propagation(event)
            return
        group_umo = extract_event_umo(event)
        user_id = extract_sender_id(event)
        is_admin = _is_bot_admin(event, self.context)
        wait_sec = self.submit_rate_limiter.check_and_record(
            "submit", group_umo=group_umo, user_id=user_id, bypass=is_admin
        )
        if wait_sec > 0.0:
            yield event.plain_result(f"投稿太频繁啦，请 {math.ceil(wait_sec)} 秒后再试~")
            stop_event_propagation(event)
            return
        full_args = extract_command_tail(
            event, ("投稿",), fallback_arg=tags_or_note
        )
        parts = await extract_submission_parts_async(
            event, context=self.context, command_names=("投稿",)
        )
        tags = [t.lstrip("#") for t in full_args.split() if t.startswith("#")]
        note = " ".join(t for t in full_args.split() if not t.startswith("#")).strip()
        text = parts["text"] or note
        res = await self.submit_handler.submit(
            text=text,
            title=note[:60] if note else "",
            tags=tags,
            images=parts["images"],
            chat_nodes=parts["chat_nodes"],
            videos=parts["videos"],
            is_bot_admin=is_admin,
        )
        yield event.plain_result(res.message)
        stop_event_propagation(event)

    @filter.command("烂史")
    async def cmd_report(self, event: AstrMessageEvent, reason: str = ""):
        group_umo = extract_event_umo(event)
        user_id = extract_sender_id(event)
        quoted_id = _extract_quoted_msg_id(event)
        full_reason = extract_command_tail(
            event, ("烂史",), fallback_arg=reason
        )
        res = self.report_handler.handle_report(
            group_umo=group_umo,
            user_id=user_id,
            quoted_bot_msg_id=quoted_id,
            raw_reason=full_reason,
        )
        yield event.plain_result(res.message)
        stop_event_propagation(event)

    @filter.command("史库")
    async def cmd_admin(self, event: AstrMessageEvent, args: str = ""):
        group_umo = extract_event_umo(event)
        authorized = _is_group_or_bot_admin(event, self.context)
        full_args = extract_command_tail(
            event, ("史库",), fallback_arg=args
        )
        reply = self.admin_handler.handle(group_umo, full_args, is_authorized=authorized)
        yield event.plain_result(reply)
        stop_event_propagation(event)

    # ------------------------------------------------------------------
    # Passive group message & OneBot notice hooks
    # ------------------------------------------------------------------
    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    async def on_group_message(self, event: AstrMessageEvent):
        group_umo = extract_event_umo(event)
        if not group_umo:
            return

        # Route OneBot v11 notice events (e.g. group_msg_emoji_like) without counting as chat
        notice = extract_onebot_notice(event)
        if notice is not None:
            if notice.get("notice_type") == "group_msg_emoji_like":
                get_msg_fn = build_onebot_get_msg_fn(
                    context=self.context, group_umo=group_umo, event=event
                )
                await self.handle_onebot_notice(
                    notice, group_umo=group_umo, get_msg=get_msg_fn
                )
            return

        self.air_reader.record_human_message(group_umo)

        quoted_id = _extract_quoted_msg_id(event)
        if quoted_id:
            user_id = extract_sender_id(event)
            msg_text = str(event.get_message_str()) if hasattr(event, "get_message_str") else ""
            # Skip explicit plugin commands (e.g. `/烂史 火星`) so they are not double-counted as reply text
            is_plugin_cmd = bool(
                msg_text
                and extract_command_tail(
                    event, ("来坨史", "搬史", "投稿", "烂史", "史库"), fallback_arg="__NONE__"
                )
                != "__NONE__"
            )
            if user_id and msg_text and not is_plugin_cmd:
                self.feedback_collector.collect_reply_text(
                    group_umo=group_umo,
                    quoted_bot_msg_id=quoted_id,
                    user_id=user_id,
                    reply_text=msg_text,
                    hub_sources=self.hub_sources,
                )

    async def handle_onebot_notice(
        self,
        raw_event: dict[str, Any],
        *,
        group_umo: str = "",
        get_msg: Optional[Any] = None,
    ) -> None:
        """Process OneBot v11 notice.group_msg_emoji_like for local collection & crowd feedback."""
        if raw_event.get("notice_type") != "group_msg_emoji_like":
            return

        effective_get_msg = get_msg or build_onebot_get_msg_fn(
            context=self.context, group_umo=group_umo
        )
        if self.local_onebot_source is not None:
            await self.local_onebot_source.handle_emoji_like_event(
                raw_event, get_msg=effective_get_msg
            )

        # Also check if group members reacted to a bot-sent meme for anonymous feedback
        gid = str(raw_event.get("group_id", "")).strip()
        umo = group_umo or (resolve_session_umo(gid, context=self.context) if gid else "")
        mid = str(raw_event.get("message_id", "")).strip()
        uid = str(raw_event.get("user_id", "")).strip()
        is_add = bool(raw_event.get("is_add", True))
        if umo and mid and uid:
            for like_item in raw_event.get("likes") or []:
                if isinstance(like_item, dict):
                    emoji_id = str(like_item.get("emoji_id", ""))
                    self.feedback_collector.collect_emoji_like(
                        group_umo=umo,
                        bot_msg_id=mid,
                        user_id=uid,
                        emoji_id=emoji_id,
                        is_add=is_add,
                        hub_sources=self.hub_sources,
                    )

    # ------------------------------------------------------------------
    # WebUI 面板（插件可视化视图，AstrBot >= 4.24.2 支持，旧版自动跳过）
    # ------------------------------------------------------------------
    def _register_web_api(self) -> None:
        register = getattr(self.context, "register_web_api", None)
        if not callable(register):
            return
        routes = (
            ("/stats", self._web_stats, ["GET"]),
            ("/settings/interval", self._web_set_interval, ["POST"]),
            ("/sources/purge", self._web_purge_source, ["POST"]),
            ("/bad/clear", self._web_clear_bad, ["POST"]),
        )
        for path, handler, methods in routes:
            try:
                register(f"/{PLUGIN_NAME}{path}", handler, methods, f"sowing-discord {path}")
            except Exception as exc:  # pragma: no cover - host dependent
                astr_logger.warning("register_web_api %s failed: %s", path, exc)

    @staticmethod
    def _web_request() -> Any:
        try:
            from astrbot.api.web import request  # type: ignore
        except Exception:
            return None
        return request

    async def _web_body(self) -> dict[str, Any]:
        req = self._web_request()
        if req is None:
            return {}
        try:
            data = await req.json(default={})
        except Exception:
            return {}
        return data if isinstance(data, dict) else {}

    def _web_query(self, key: str) -> str:
        req = self._web_request()
        if req is None:
            return ""
        try:
            return str(req.query.get(key, "") or "")
        except Exception:
            return ""

    async def _web_stats(self) -> dict[str, Any]:
        return {"data": self.panel_snapshot(self._web_query("group"))}

    async def _web_set_interval(self) -> dict[str, Any]:
        body = await self._web_body()
        try:
            seconds = int(body.get("seconds", 0))
        except (TypeError, ValueError):
            seconds = 0
        if seconds < 60 or seconds > 86400:
            return {"status": "error", "message": "抓取间隔需在 60 ~ 86400 秒之间"}
        saved = self.set_sync_interval(seconds)
        return {"data": {"saved": saved, "interval_sec": self.sync_interval_sec()}}

    async def _web_purge_source(self) -> dict[str, Any]:
        body = await self._web_body()
        sid = str(body.get("source_id", "") or "").strip()
        if not sid:
            return {"status": "error", "message": "缺少 source_id"}
        return {"data": await self.purge_source_cache(sid)}

    async def _web_clear_bad(self) -> dict[str, Any]:
        body = await self._web_body()
        sid = str(body.get("source_id", "") or "").strip()
        removed = self.db.clear_bad(sid or None)
        return {"data": {"removed": removed, "scope": sid or "all"}}

    async def purge_source_cache(self, source_id: str) -> dict[str, Any]:
        """Drop one source's cached items, sent records and already-downloaded media."""
        evicted = 0
        for item in self.db.get_items_by_source(source_id):
            for url in extract_media_urls_from_item(item):
                try:
                    self.media_cache.evict_url(url)
                    evicted += 1
                except Exception:
                    continue
        res = self.db.purge_source(source_id)
        res["media_evicted"] = evicted
        res["source_id"] = source_id
        return res

    def _panel_groups(self) -> list[dict[str, str]]:
        umos: list[str] = []
        for raw in self.config.get("target_groups") or []:
            raw = str(raw).strip()
            if not raw:
                continue
            try:
                umos.append(resolve_session_umo(raw, context=self.context))
            except Exception:
                umos.append(raw)
        for row in self.db.list_group_settings():
            umos.append(str(row.get("group_umo") or ""))

        groups: list[dict[str, str]] = []
        seen: set[str] = set()
        for umo in umos:
            if not umo or umo in seen:
                continue
            seen.add(umo)
            groups.append({"umo": umo, "label": umo.split(":")[-1] or umo})
        return groups

    def panel_snapshot(self, group_umo: str = "") -> dict[str, Any]:
        """Read-only data payload rendered by views/sources/index.html."""
        groups = self._panel_groups()
        group = group_umo or (groups[0]["umo"] if groups else "")
        settings = (
            self.db.get_group_settings(group, defaults=self.default_group_settings)
            if group
            else dict(self.default_group_settings)
        )
        max_nsfw = int(settings.get("max_nsfw", 1))
        rows = self.db.get_source_stats(group, max_nsfw=max_nsfw) if group else []
        by_source = {r["source_id"]: r for r in rows}
        configured = {src.source_id for src in self.sources}

        sources: list[dict[str, Any]] = []
        for src in self.sources:
            stat = by_source.get(src.source_id, {})
            cursor = self.db.get_source_cursor(src.source_id) or {}
            sources.append(
                {
                    "source_id": src.source_id,
                    "label": self._source_label(src.source_id),
                    "type": src.source_type,
                    "enabled": bool(src.enabled),
                    "cached": int(stat.get("cached", 0)),
                    "unsent": int(stat.get("unsent", 0)),
                    "sent": int(stat.get("sent", 0)),
                    "bad": int(stat.get("bad", 0)),
                    "last_sync_at": int(cursor.get("last_sync_at", 0) or 0),
                    "fail_count": int(cursor.get("fail_count", 0) or 0),
                    "backoff_until": int(cursor.get("backoff_until", 0) or 0),
                }
            )
        sources.sort(key=lambda s: (s["type"] != "rss", -s["cached"], s["label"]))

        orphans = [r for r in rows if r["source_id"] not in configured]
        return {
            "group": group,
            "groups": groups,
            "sources": sources,
            "orphans": sorted(orphans, key=lambda r: -int(r.get("cached", 0)))[:10],
            "interval_sec": self.sync_interval_sec(),
            "totals": {
                "cached": sum(s["cached"] for s in sources),
                "unsent": sum(s["unsent"] for s in sources),
                "sent": sum(s["sent"] for s in sources),
                "bad": sum(s["bad"] for s in sources),
            },
            "server_time": int(time.time()),
        }

    async def terminate(self) -> None:
        """Gracefully cancel background loops and release sockets/DB."""
        for task in self._bg_tasks:
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

        for src in self.sources:
            await src.close()
        await self.media_cache.close()
        self.db.close()
