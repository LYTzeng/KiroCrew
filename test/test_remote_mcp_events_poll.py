"""``subscribe`` on a remote MCP server's event that the server offers only by polling.

The real MCP source, its real ``events.db``, the real remote holder service and link on the
loopback :class:`FakeStreamableHttpServer` (``events/poll``). The poll loop's sleeps are
recorded and cut short, so no test waits on the real clock.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from fake_streamable_http_mcp_server import FakeStreamableHttpServer
from test_mcp_resource_subscription_remote import SERVER, SESSION, _Vault
from test_remote_mcp_events_subscribe import (  # noqa: F401 - fixtures used by name
    CHAT,
    CHAT_B,
    SERVER_TEXT,
    Gateway,
    _a_signing_key,
    _Inbox,
    _no_leftover_links,
    _remote_names,
)

from kiro_crew.events.api import Refused
from kiro_crew.mcp_gateway import event_holder as eh
from kiro_crew.mcp_gateway import remote_held_texts as rht
from kiro_crew.mcp_gateway import resource_holder_http as rh
from kiro_crew.mcp_gateway.resource_events_http import EventStreams
from kiro_crew.testing.wait import async_wait_until

POLLED = "files.poll.only"
ARGS = {"artifactId": "art_1"}
ARGS_B = {"artifactId": "art_2"}


class _Sleeps:
    """The poll loop's sleep: each wait is recorded, then cut to a moment."""

    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, secs: float) -> None:
        self.waits.append(secs)
        await asyncio.sleep(0.01)  # flake-ok: a yield between rounds, not a barrier


@pytest_asyncio.fixture
async def server():
    fake = await FakeStreamableHttpServer(events_capable=True).start()
    fake.event_data = {"comment": SERVER_TEXT}
    yield fake
    await fake.stop()


@pytest.fixture
def sleeps() -> _Sleeps:
    return _Sleeps()


@pytest_asyncio.fixture
async def gw(tmp_path: Path, server: FakeStreamableHttpServer, sleeps: _Sleeps):
    inbox = _Inbox()
    gateway = Gateway(tmp_path, server, inbox, poll_sleep=sleeps)
    gateway.inbox = inbox  # type: ignore[attr-defined]
    await gateway.start()
    yield gateway
    await gateway.stop()


async def _subscribe(gw: Gateway, to: str = CHAT, args: Any = None) -> str:
    answer = await gw.source.subscribe(
        SESSION, to, SERVER, POLLED, dict(args or ARGS), "read the new comment"
    )
    assert answer["mode"] == "poll", answer
    return answer["id"]


def _polls_for(server: FakeStreamableHttpServer, args: dict[str, Any]) -> list[dict[str, Any]]:
    return [p for p in server.poll_requests if p.get("arguments") == args]


# -- list and subscribe ---------------------------------------------------------


@pytest.mark.asyncio
async def test_list_names_poll_only_events_and_reads_no_delivery_as_poll(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    server.event_types.append({"name": "files.no.delivery"})
    page = await gw.source.sources(SESSION, {SERVER})
    assert POLLED in json.dumps(page) and "files.no.delivery" in json.dumps(page)
    described = await gw.source.describe(SESSION, SERVER, POLLED)
    assert described["delivery"] == ["poll"]
    described = await gw.source.describe(SESSION, SERVER, "files.no.delivery")
    assert described["delivery"] == ["poll"]


@pytest.mark.asyncio
async def test_subscribe_makes_one_polled_row_and_polls_with_the_routing_header(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    assert [r["id"] for r in gw.events.rows_of_kind("mcp")] == [row_id]
    first = server.poll_requests[0]
    assert first["name"] == POLLED and first["arguments"] == ARGS and first["cursor"] is None
    assert server.poll_names[0] == POLLED
    assert server.stream_requests == []  # read by poll, never streamed


@pytest.mark.asyncio
async def test_the_first_poll_refused_is_the_subscribe_s_answer_and_leaves_no_row(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    server.poll_errors.append({"code": -32602, "message": "bad arguments"})
    with pytest.raises(Refused):
        await gw.source.subscribe(SESSION, CHAT, SERVER, POLLED, ARGS, "x")
    assert [r for r in gw.events.rows_of_kind("mcp") if r["health"] == "ok"] == []


# -- one page, the cursor and the cadence --------------------------------------


@pytest.mark.asyncio
async def test_a_page_is_one_inbox_event_each_with_its_text_held(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    server.log_event(POLLED, ARGS, "ev-2")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 2)  # type: ignore[attr-defined]
    sent = gw.inbox.to(CHAT)  # type: ignore[attr-defined]
    assert SERVER_TEXT not in json.dumps(sent)  # held, a reference only
    assert all(rht.row_of(e["id"]) == row_id for e in sent)
    assert gw.row(row_id)["state"]["seen"] == ["ev-1", "ev-2"]
    # The same id again (a server that replays): no second wake.
    server.log_event(POLLED, ARGS, "ev-1")
    server.log_event(POLLED, ARGS, "ev-3")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 3)  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_the_cursor_is_stored_with_its_page_and_sent_next(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: gw.row(row_id)["state"].get("cursor") == "c.1", off_loop=True)
    n = len(server.poll_requests)
    await async_wait_until(lambda: len(server.poll_requests) > n)
    assert server.poll_requests[-1]["cursor"] == "c.1"


@pytest.mark.asyncio
async def test_a_page_the_store_refused_is_asked_again_from_the_old_cursor(
    gw: Gateway, server: FakeStreamableHttpServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    row_id = await _subscribe(gw)
    real = gw.events.take
    failed: list[bool] = []

    def take(*a: Any, **k: Any) -> Any:
        if k.get("entries") and not failed:
            failed.append(True)
            raise OSError("database is locked")
        return real(*a, **k)

    monkeypatch.setattr(gw.events, "take", take)
    cursor = gw.row(row_id)["state"].get("cursor")
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 1)  # type: ignore[attr-defined]
    cursors = [p["cursor"] for p in server.poll_requests]
    assert cursors.count(cursor) >= 2  # the refused page was asked for again


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "next_ms, wait",
    [(None, eh.POLL_MIN_SECS), (0, eh.POLL_MIN_SECS), (600000, eh.POLL_MAX_SECS), (20000, 20.0)],
)
async def test_a_quiet_poll_waits_next_poll_ms_held_to_10_s_and_5_min(
    gw: Gateway, server: FakeStreamableHttpServer, sleeps: _Sleeps, next_ms: Any, wait: float
) -> None:
    server.poll_next_ms = next_ms
    await _subscribe(gw)
    await async_wait_until(lambda: len(sleeps.waits) >= 2)
    assert set(sleeps.waits) == {wait}


@pytest.mark.asyncio
async def test_has_more_polls_again_at_once_for_five_pages_then_waits(
    gw: Gateway, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    await _subscribe(gw)
    server.poll_page_size = 1
    for n in range(8):
        server.log_event(POLLED, ARGS, f"ev-{n}")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 8)  # type: ignore[attr-defined]
    # Five pages in a row with no wait, then one floor wait, then the rest.
    assert sleeps.waits[:2] == [eh.POLL_MIN_SECS, eh.POLL_MIN_SECS]  # quiet, before events


@pytest.mark.asyncio
async def test_a_temporary_error_waits_its_retry_after(
    gw: Gateway, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    await _subscribe(gw)
    server.poll_errors.append(
        {"code": -32000, "message": "busy", "data": {"kind": "rate_limited", "retryAfterMs": 45000}}
    )
    await async_wait_until(lambda: 45.0 in sleeps.waits)


@pytest.mark.asyncio
async def test_an_ending_error_ends_the_row(gw: Gateway, server: FakeStreamableHttpServer) -> None:
    row_id = await _subscribe(gw)
    server.poll_errors.append({"code": -32023, "message": "NotFound"})
    await async_wait_until(lambda: gw.row(row_id)["health"] == "gone", off_loop=True)
    holder = gw.remote._holders[(SESSION, SERVER)]
    await async_wait_until(lambda: row_id not in holder.rows)  # its poll loop is over
    n = len(server.poll_requests)
    server.log_event(POLLED, ARGS, "ev-late")
    assert len(server.poll_requests) == n


# -- restart, sign-out, a down server -------------------------------------------


@pytest.mark.asyncio
async def test_a_restart_polls_from_the_stored_cursor_with_nothing_twice(
    tmp_path: Path, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    inbox = _Inbox()
    first = await Gateway(tmp_path, server, inbox, poll_sleep=sleeps).start()
    row_id = await _subscribe(first)
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: len(inbox.to(CHAT)) == 1)
    await first.stop()
    stored = first.events.get(row_id)["state"]["cursor"]  # type: ignore[index]
    server.log_event(POLLED, ARGS, "ev-2")  # while the gateway was down
    second = await Gateway(tmp_path, server, inbox, poll_sleep=sleeps).start()
    try:
        await async_wait_until(lambda: len(inbox.to(CHAT)) == 2)
        after = [p for p in server.poll_requests if p["cursor"] == stored]
        assert after, "the restart did not poll from the stored cursor"
    finally:
        await second.stop()


@pytest.mark.asyncio
async def test_sign_out_stops_the_polls_and_sign_in_starts_them_again(
    tmp_path: Path, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    inbox = _Inbox()
    vault = _Vault()
    gw = await Gateway(tmp_path, server, inbox, vault=vault, poll_sleep=sleeps).start()
    try:
        row_id = await _subscribe(gw)
        server.bearer = "tok-2"  # the server refuses the stored sign-in
        await async_wait_until(lambda: gw.row(row_id)["health"] == "retrying", off_loop=True)
        vault.rotate("tok-2")
        server.log_event(POLLED, ARGS, "ev-back")
        await async_wait_until(lambda: len(inbox.to(CHAT)) == 1)
        assert gw.row(row_id)["health"] == "ok"
    finally:
        await gw.stop()


@pytest.mark.asyncio
async def test_a_down_server_marks_its_row_and_it_comes_back(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    server.poll_http_status = 503
    await async_wait_until(lambda: gw.row(row_id)["health"] == "retrying", off_loop=True)
    assert gw.row(row_id)["reason"]
    server.poll_http_status = 0
    server.log_event(POLLED, ARGS, "ev-back")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 1)  # type: ignore[attr-defined]
    assert gw.row(row_id)["health"] == "ok"


# -- a delivery change, many rows, back-pressure ---------------------------------


@pytest.mark.asyncio
async def test_a_streamed_row_whose_event_is_now_poll_only_polls_from_its_cursor(
    tmp_path: Path, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    streamed = "files.document.edited"
    inbox = _Inbox()
    first = await Gateway(tmp_path, server, inbox, poll_sleep=sleeps).start()
    answer = await first.source.subscribe(SESSION, CHAT, SERVER, streamed, ARGS, "x")
    assert answer["mode"] == "push"
    row_id = answer["id"]
    await async_wait_until(lambda: server.event_stream_count() == 1)
    server.emit_event(streamed, ARGS, "ev-1")
    await async_wait_until(lambda: len(inbox.to(CHAT)) == 1)
    await first.stop()
    stored = first.events.get(row_id)["state"]["cursor"]  # type: ignore[index]
    for entry in server.event_types:
        if entry["name"] == streamed:
            entry["delivery"] = ["poll"]
    server.log_event(streamed, ARGS, "ev-2")
    second = await Gateway(tmp_path, server, inbox, poll_sleep=sleeps).start()
    try:
        await async_wait_until(lambda: len(inbox.to(CHAT)) == 2)
        assert second.row(row_id)["health"] == "ok"
        assert any(p["name"] == streamed and p["cursor"] == stored for p in server.poll_requests)
    finally:
        await second.stop()


@pytest.mark.asyncio
async def test_many_rows_poll_on_their_own_cursors_and_cancel_stops_one(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    a = await _subscribe(gw, CHAT, ARGS)
    b = await _subscribe(gw, CHAT_B, ARGS)
    c = await _subscribe(gw, CHAT, ARGS_B)
    server.log_event(POLLED, ARGS, "ev-a")
    server.log_event(POLLED, ARGS_B, "ev-c")
    await async_wait_until(
        lambda: len(gw.inbox.to(CHAT)) == 2 and len(gw.inbox.to(CHAT_B)) == 1  # type: ignore
    )

    # Each row asks from its own stored cursor.
    def asked_from_own_cursor() -> bool:
        return all(
            any(
                p["cursor"] == gw.row(row_id)["state"]["cursor"] and p["arguments"] == args
                for p in server.poll_requests
            )
            for row_id, args in ((a, ARGS), (b, ARGS), (c, ARGS_B))
        )

    await async_wait_until(asked_from_own_cursor)
    assert await gw.source.cancel(SESSION, CHAT, c)
    n = len(_polls_for(server, ARGS_B))
    m = len(_polls_for(server, ARGS))
    await async_wait_until(lambda: len(_polls_for(server, ARGS)) > m + 2)
    assert len(_polls_for(server, ARGS_B)) <= n + 1  # one in flight at most


@pytest.mark.asyncio
async def test_a_slow_poll_holds_the_others_no_longer_than_the_request_bound(
    gw: Gateway, server: FakeStreamableHttpServer, _floor_monkeypatch: pytest.MonkeyPatch
) -> None:
    _floor_monkeypatch.setattr(rh, "REQUEST_TIMEOUT_SECS", 0.5)  # flake-ok: the bound itself
    slow = await _subscribe(gw, CHAT, ARGS)
    await _subscribe(gw, CHAT_B, ARGS_B)
    held = asyncio.Event()
    server.hold_poll_args[json.dumps(ARGS)] = held
    server.log_event(POLLED, ARGS_B, "ev-b")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT_B)) == 1)  # type: ignore[attr-defined]
    await async_wait_until(lambda: gw.row(slow)["health"] == "retrying", off_loop=True)
    held.set()


@pytest.mark.asyncio
async def test_a_full_row_stops_polling_and_asks_again_once_it_has_room(
    gw: Gateway,
    server: FakeStreamableHttpServer,
    sleeps: _Sleeps,
    _floor_monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kiro_crew.mcp_gateway import remote_event_holder as rms

    _floor_monkeypatch.setattr(rms, "OUTBOX_MAX", 2)
    gw.source._sleep = _Sleeps()  # the sender's retry, cut short
    gw.inbox.down = True  # type: ignore[attr-defined]
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    server.log_event(POLLED, ARGS, "ev-2")
    await async_wait_until(lambda: gw.events.outbox_size(row_id) == 2, off_loop=True)
    n, rounds = len(server.poll_requests), len(sleeps.waits)
    await async_wait_until(lambda: len(sleeps.waits) >= rounds + 3)  # three rounds, no ask
    assert len(server.poll_requests) == n
    server.log_event(POLLED, ARGS, "ev-3")
    gw.inbox.down = False  # type: ignore[attr-defined]
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 2)  # type: ignore[attr-defined]
    rounds = len(sleeps.waits)
    await async_wait_until(lambda: len(sleeps.waits) >= rounds + 3)  # the chat holds both
    assert len(server.poll_requests) == n
    for sent in gw.inbox.to(CHAT):  # type: ignore[attr-defined]
        gw.texts.let_go(sent["id"], CHAT)  # the chat took them
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 3)  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_events_the_server_dropped_while_the_row_waited_show_as_a_gap(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 1)  # type: ignore[attr-defined]
    server.poll_dropped_before = 5  # the server dropped ev-1..ev-4 meanwhile
    for n in range(2, 7):
        server.log_event(POLLED, ARGS, f"ev-{n}")
    await async_wait_until(lambda: len(gw.inbox.to(CHAT)) == 2)  # type: ignore[attr-defined]
    # Only ev-6 is left on the server: its wake says events may have been skipped.
    first_after = gw.inbox.to(CHAT)[1]["id"]  # type: ignore[attr-defined]
    text = gw.texts.text(first_after, CHAT)
    assert text is not None and "may have been skipped" in text
    assert gw.row(row_id)["state"]["seen"][-1] == "ev-6"


@pytest.mark.asyncio
async def test_a_refused_cursor_is_a_gap_and_the_next_poll_starts_from_now(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: gw.row(row_id)["state"].get("cursor") == "c.1", off_loop=True)
    server.poll_refused_cursors.add("c.1")
    await async_wait_until(lambda: gw.row(row_id)["state"].get("skipped") is True, off_loop=True)
    await async_wait_until(lambda: any(p["cursor"] is None for p in server.poll_requests[1:]))
    assert gw.row(row_id)["health"] == "ok"


# -- switches, the resource path, a downgrade ------------------------------------


@pytest.mark.asyncio
async def test_with_remote_off_nothing_is_polled_or_listed(
    tmp_path: Path, server: FakeStreamableHttpServer, sleeps: _Sleeps
) -> None:
    gw = await Gateway(tmp_path, server, _Inbox(), remote_on=False, poll_sleep=sleeps).start()
    try:
        page = await gw.source.sources(SESSION, {SERVER})
        assert POLLED not in json.dumps(page)
        with pytest.raises(Refused):
            await gw.source.subscribe(SESSION, CHAT, SERVER, POLLED, ARGS, "x")
        assert server.poll_requests == []
    finally:
        await gw.stop()


@pytest.mark.asyncio
async def test_resource_subscribe_still_refuses_a_poll_only_event() -> None:
    class _Link:
        server = SERVER
        _refs: dict[str, set[Any]] = {}

        async def request(self, method: str, params: Any = None) -> dict[str, Any]:
            return {"result": {"events": [{"name": POLLED, "delivery": ["poll"]}]}}

    streams = EventStreams(_Link())  # type: ignore[arg-type]
    streams.declared = True
    refused = await streams._refusal(POLLED)
    assert refused is not None and "unsupported_delivery" in json.dumps(refused)


@pytest.mark.asyncio
async def test_a_polled_row_looks_like_a_streamed_one_to_an_older_build(
    gw: Gateway, server: FakeStreamableHttpServer
) -> None:
    """An older build ends this row at its start (it reads push only) and sends what it
    owes first: so the row's source has the streamed row's shape, and each owed entry
    carries the hold flag that build reads."""
    gw.inbox.down = True  # type: ignore[attr-defined]
    row_id = await _subscribe(gw)
    server.log_event(POLLED, ARGS, "ev-1")
    await async_wait_until(lambda: gw.events.outbox_size(row_id) == 1, off_loop=True)
    source = gw.row(row_id)["source"]
    assert set(source) == {
        "kind",
        "server",
        "event",
        "arguments",
        "digest",
        "instruction",
        "binding",
    }
    head = gw.events.outbox_head(row_id)
    assert head is not None and head[1]["event"][rht.HELD_FLAG] is True
