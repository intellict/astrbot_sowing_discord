"""Tests for the WebUI source panel data layer and bad-item protections."""

from __future__ import annotations

import time

import pytest

from commands.manual_pull import ManualPullHandler
from main import SowingDiscordPlugin
from models.meme import MemeBlock, MemeItem
from pipeline.dedup import Deduplicator
from pipeline.filter import MemeFilter
from sinks.astrbot_sink import DeliveryResult
from storage.db import SowingDB

GROUP = "aiocqhttp:GroupMessage:100"


def _make_db() -> SowingDB:
    return SowingDB(":memory:")


def _item(item_id: str, source_id: str, *, with_image: bool = True) -> MemeItem:
    blocks = [MemeBlock(type="text", text=f"配文 {item_id}")]
    if with_image:
        blocks.append(MemeBlock(type="image", url="https://img.example.org/a.jpg"))
    return MemeItem(
        id=item_id, source_type="rss", hub_id=source_id, title="t", blocks=blocks
    )


class _StubSink:
    """Fails whenever the chain still contains an image."""

    def __init__(self, image_ok: bool = False, all_ok: bool = False):
        self.image_ok = image_ok
        self.all_ok = all_ok
        self.calls = 0

    async def deliver(self, item, group_umo, *, commentary=None):
        self.calls += 1
        if self.all_ok:
            return DeliveryResult(ok=True, bot_msg_id="m-ok")
        has_image = any(b.type in ("image", "gif") for b in item.blocks)
        if has_image and not self.image_ok:
            return DeliveryResult(
                ok=False,
                error="Failed to download file from http URL ... HTTP status code: 404",
            )
        return DeliveryResult(ok=True, bot_msg_id="m-text")


class _StubCommentary:
    async def generate(self, item, *, probability: float = 0.0, umo: str = "") -> str:
        return ""


def _handler(db: SowingDB, sink) -> ManualPullHandler:
    return ManualPullHandler(
        db=db,
        dedup=Deduplicator(db),
        meme_filter=MemeFilter(),
        sink=sink,
        commentary=_StubCommentary(),
        sources=[],
        default_group_settings={},
    )


def test_source_stats_count_cached_unsent_sent_and_bad_per_group() -> None:
    db = _make_db()
    for idx in range(3):
        db.upsert_item(_item(f"a{idx}", "rss:aaa"), source_id="rss:aaa")
    for idx in range(2):
        db.upsert_item(_item(f"b{idx}", "rss:bbb"), source_id="rss:bbb")

    # 一个源搬过一条，另一个源一条都没搬
    db.mark_sent(GROUP, "rss:a0")
    db.mark_bad("rss:b0", source_id="rss:bbb", reason="404")

    stats = {row["source_id"]: row for row in db.get_source_stats(GROUP)}
    assert stats["rss:aaa"]["cached"] == 3
    assert stats["rss:aaa"]["unsent"] == 2
    assert stats["rss:aaa"]["sent"] == 1
    assert stats["rss:aaa"]["bad"] == 0

    assert stats["rss:bbb"]["cached"] == 2
    assert stats["rss:bbb"]["unsent"] == 1  # 一条坏条目不算"可搬"
    assert stats["rss:bbb"]["bad"] == 1

    # 未搬是分群口径：换个群所有条目都还没搬
    other = {row["source_id"]: row for row in db.get_source_stats("aiocqhttp:GroupMessage:200")}
    assert other["rss:aaa"]["unsent"] == 3
    assert other["rss:aaa"]["sent"] == 0


def test_bad_item_is_never_picked_again() -> None:
    db = _make_db()
    db.upsert_item(_item("x1", "rss:aaa"), source_id="rss:aaa")
    assert len(db.get_unsent_candidates(GROUP, limit=10)) == 1

    db.mark_bad("rss:x1", source_id="rss:aaa", reason="404")
    assert db.is_bad("rss:x1") is True
    assert db.get_unsent_candidates(GROUP, limit=10) == []
    assert db.count_unsent(GROUP) == 0

    assert db.clear_bad("rss:aaa") == 1
    assert len(db.get_unsent_candidates(GROUP, limit=10)) == 1


def test_purge_source_only_clears_that_source() -> None:
    db = _make_db()
    db.upsert_item(_item("a1", "rss:aaa"), source_id="rss:aaa")
    db.upsert_item(_item("b1", "rss:bbb"), source_id="rss:bbb")
    db.mark_sent(GROUP, "rss:a1")
    db.mark_sent(GROUP, "rss:b1")
    db.mark_bad("rss:a1", source_id="rss:aaa", reason="404")

    res = db.purge_source("rss:aaa")
    assert res["items"] == 1
    assert res["sent_records"] == 1
    assert res["bad_marks"] == 1

    assert db.get_item("rss:a1") is None
    assert db.get_item("rss:b1") is not None
    assert db.is_sent(GROUP, "rss:b1") is True
    assert db.count_bad() == 0


@pytest.mark.asyncio
async def test_broken_image_falls_back_to_text_and_counts_as_sent() -> None:
    db = _make_db()
    db.upsert_item(_item("t1", "rss:aaa"), source_id="rss:aaa")
    sink = _StubSink(image_ok=False)  # 图片一律 404，纯文字能发
    handler = _handler(db, sink)

    res = await handler.pull_and_deliver(GROUP)
    assert res.ok is True
    assert "纯文字" in res.message
    assert sink.calls == 2  # 先试图文，再试纯文字
    assert db.is_sent(GROUP, "rss:t1") is True
    assert db.is_bad("rss:t1") is False


@pytest.mark.asyncio
async def test_total_failure_marks_item_bad_and_skips_it() -> None:
    db = _make_db()
    db.upsert_item(_item("t2", "rss:aaa"), source_id="rss:aaa")
    sink = _StubSink(image_ok=False)
    # 只剩一个纯图片条目时，纯文字兜底也没东西可发
    db.purge_source("rss:aaa")
    db.upsert_item(
        MemeItem(
            id="img-only",
            source_type="rss",
            hub_id="rss:aaa",
            blocks=[MemeBlock(type="image", url="https://img.example.org/dead.jpg")],
        ),
        source_id="rss:aaa",
    )
    handler = _handler(db, sink)

    res = await handler.pull_and_deliver(GROUP)
    assert res.ok is False
    assert "标记坏条目" in res.message
    assert db.is_bad("rss:img-only") is True
    assert db.is_sent(GROUP, "rss:img-only") is False

    # 下次再搬不会再抽到这条
    res2 = await handler.pull_and_deliver(GROUP)
    assert res2.ok is False
    assert "掏空" in res2.message


def test_rss_source_id_is_stable_and_url_based() -> None:
    a = SowingDiscordPlugin._rss_source_id("https://rsshub.app/telegram/channel/AAA")
    b = SowingDiscordPlugin._rss_source_id("https://rsshub.app/telegram/channel/AAA")
    c = SowingDiscordPlugin._rss_source_id("https://rsshub.app/telegram/channel/BBB")
    assert a == b
    assert a != c
    assert a.startswith("rss:")
    assert SowingDiscordPlugin._default_rss_label(
        "https://rsshub.app/telegram/channel/AAA"
    ) == "rsshub.app/telegram/channel/AAA"


def test_panel_snapshot_totals_and_orphans() -> None:
    """panel_snapshot must not explode without an AstrBot context and should flag orphans."""
    db = _make_db()
    db.upsert_item(_item("o1", "rss:gone"), source_id="rss:gone")
    db.upsert_item(_item("n1", "rss:live"), source_id="rss:live")

    from sources.rss_source import RssSource

    live = RssSource(
        source_id="rss:live",
        feed_url="https://rsshub.app/telegram/channel/AAA",
        db=db,
    )
    plugin = SowingDiscordPlugin.__new__(SowingDiscordPlugin)
    plugin.db = db
    plugin.sources = [live]
    plugin.rss_labels = {"rss:live": "TG 测试源"}
    plugin.hub_sources = {}
    plugin.default_group_settings = {"max_nsfw": 1, "cooldown_sec": 5400, "blocked_tags": []}
    plugin.config = {"target_groups": [GROUP], "sync_interval_sec": 300}
    plugin.context = None

    snap = plugin.panel_snapshot(GROUP)
    assert snap["group"] == GROUP
    assert snap["interval_sec"] == 300
    assert snap["totals"]["cached"] == 1
    assert snap["totals"]["unsent"] == 1
    assert snap["sources"][0]["label"] == "TG 测试源"
    assert snap["orphans"] and snap["orphans"][0]["source_id"] == "rss:gone"


def test_sync_interval_is_clamped_and_persisted_in_memory() -> None:
    plugin = SowingDiscordPlugin.__new__(SowingDiscordPlugin)
    plugin.config = {"sync_interval_sec": 300}
    plugin._config_obj = None
    import asyncio

    plugin._sync_wake = asyncio.Event()

    assert plugin.sync_interval_sec() == 300
    plugin.set_sync_interval(5)
    assert plugin.config["sync_interval_sec"] == 60
    plugin.set_sync_interval(999999)
    assert plugin.config["sync_interval_sec"] == 86400
    plugin.set_sync_interval(600)
    assert plugin.sync_interval_sec() == 600
    assert plugin._sync_wake.is_set() is True


def test_source_stats_ignore_items_from_other_groups() -> None:
    db = _make_db()
    db.upsert_item(_item("g1", "rss:aaa"), source_id="rss:aaa", fetched_at=int(time.time()))
    db.mark_sent("aiocqhttp:GroupMessage:9", "rss:g1")
    stats = {r["source_id"]: r for r in db.get_source_stats(GROUP)}
    assert stats["rss:aaa"]["sent"] == 0
    assert stats["rss:aaa"]["unsent"] == 1


@pytest.mark.asyncio
async def test_purge_source_cache_also_evicts_media() -> None:
    """The panel's clear button must drop DB rows and already-downloaded media files."""
    db = _make_db()
    db.upsert_item(_item("p1", "rss:aaa"), source_id="rss:aaa")
    evicted: list[str] = []

    class _Cache:
        def evict_url(self, url: str) -> None:
            evicted.append(url)

    plugin = SowingDiscordPlugin.__new__(SowingDiscordPlugin)
    plugin.db = db
    plugin.media_cache = _Cache()

    res = await plugin.purge_source_cache("rss:aaa")
    assert res["items"] == 1
    assert res["media_evicted"] >= 1
    assert "https://img.example.org/a.jpg" in evicted
    assert db.get_item("rss:p1") is None
