"""Who may change a Bot's MCP event subscription, and how an update is kept from racing.

``docs/system-specs/modules/bot-subscription-parity.md`` ("Who may change a Bot's row")
states each case. A row a Bot owns (``events/bot_rows.py``) changes only in its owner's own
trusted turn (``dashboard/owner_turn.py``), asked by ``bot_rows.may_change`` at every
create, update and cancel; a row with no owner keeps its session's rules.
"""

from __future__ import annotations

import asyncio
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_bot_inbox import BINDING, BOT, CHAT, OWNER, _bound, _slot
from test_bot_subscription_parity import LISTED, _AnySession
from test_events_mcp_source import _Holder, _Inbox, _source

from kiro_crew.dashboard.mcp_event_sink import McpEvents, answer
from kiro_crew.dashboard.owner_turn import asker, call_asker, owners_own_turn
from kiro_crew.events.api import Refused
from kiro_crew.events.local import LocalEvents, revision_of
from kiro_crew.events.mcp_source import McpSource

FIRST = "dashboard:member-momo"
NAMED = ("fake", "thing.happened")


def _yes() -> bool:
    return True


def _no() -> bool:
    return False


def _made(tmp_path: Path) -> McpSource:
    return _source(tmp_path, _Inbox(), _AnySession({"fake": _Holder(LISTED)}))


async def _owned(source: McpSource, text: str = "Look.") -> str:
    held = await source.subscribe(
        FIRST, BOT, *NAMED, {"topic": "a"}, text, owner=OWNER, owner_turn=_yes
    )
    return str(held["id"])


def _stored(source: McpSource, row_id: str) -> dict[str, Any]:
    row = source._events.get(row_id)
    assert row is not None
    return row


@pytest.mark.asyncio
async def test_the_owners_turn_creates_updates_and_cancels_the_bots_row(tmp_path: Path) -> None:
    source = _made(tmp_path)
    row = await _owned(source)
    [listed] = (await source.rows(FIRST, BOT, owner=OWNER))["rows"]
    done = await source.update(
        FIRST,
        BOT,
        row,
        listed["revision"],
        "Look closer.",
        named=NAMED,
        owner=OWNER,
        owner_turn=_yes,
    )
    assert done == {"id": row, "revision": revision_of(_stored(source, row))}
    assert done["revision"] != listed["revision"]
    assert _stored(source, row)["source"]["instruction"] == "Look closer."
    assert await source.cancel(FIRST, BOT, row, owner=OWNER, owner_turn=_yes) is True
    assert source._events.get(row) is None
    await source.close()


@pytest.mark.asyncio
async def test_a_turn_that_is_not_the_owners_changes_nothing(tmp_path: Path) -> None:
    """A wake, another chat's message, a job, a sub-agent or a teammate: each reaches
    ``may_change`` as a turn that is not the owner's, and nothing is saved."""
    source = _made(tmp_path)
    with pytest.raises(Refused) as made:
        await source.subscribe(FIRST, BOT, *NAMED, {"topic": "b"}, "Look.", owner=OWNER)
    assert made.value.code == "not_owner_turn"
    assert source._events.all_rows() == []
    row = await _owned(source)
    before = _stored(source, row)
    with pytest.raises(Refused):
        # The same call from another of the Bot's sessions only replaces text: refused too.
        await source.subscribe(
            "slack:1", BOT, *NAMED, {"topic": "a"}, "Other.", owner=OWNER, owner_turn=_no
        )
    with pytest.raises(Refused):
        await source.update(
            FIRST, BOT, row, revision_of(before), "Other.", named=NAMED, owner=OWNER
        )
    with pytest.raises(Refused):
        await source.cancel(FIRST, BOT, row, owner=OWNER, owner_turn=_no)
    assert _stored(source, row) == before
    await source.close()


@pytest.mark.asyncio
async def test_a_turn_that_stops_being_the_owners_before_the_save_saves_nothing(
    tmp_path: Path,
) -> None:
    source = _made(tmp_path)
    asked: list[bool] = []

    def once() -> bool:
        asked.append(True)
        return len(asked) == 1

    with pytest.raises(Refused):
        await source.subscribe(
            FIRST, BOT, *NAMED, {"topic": "a"}, "Look.", owner=OWNER, owner_turn=once
        )
    assert len(asked) == 2 and source._events.all_rows() == []
    await source.close()


@pytest.mark.asyncio
async def test_a_stale_revision_is_a_conflict_and_two_edits_at_once_give_one(
    tmp_path: Path,
) -> None:
    source = _made(tmp_path)
    row = await _owned(source)
    revision = revision_of(_stored(source, row))

    async def edit(text: str) -> Any:
        try:
            return await source.update(
                FIRST, BOT, row, revision, text, named=NAMED, owner=OWNER, owner_turn=_yes
            )
        except Refused as refused:
            return refused.code

    results = await asyncio.gather(edit("One."), edit("Two."))
    assert sorted(map(str, results)).count("revision_conflict") == 1
    won = next(r for r in results if isinstance(r, dict))
    assert revision_of(_stored(source, row)) == won["revision"] != revision
    with pytest.raises(Refused) as stale:
        await source.update(
            FIRST, BOT, row, revision, "Three.", named=NAMED, owner=OWNER, owner_turn=_yes
        )
    assert stale.value.code == "revision_conflict"
    await source.close()


def test_the_store_swaps_on_one_revision_once_across_threads(tmp_path: Path) -> None:
    """The compare-and-swap is in the store's write transaction, not only under the
    source's lock: two writers of one revision, one wins."""
    events = LocalEvents(tmp_path / "events.db", _Inbox())
    events.put(
        subscription={
            "id": "evs_1",
            "made_by": FIRST,
            "to": BOT,
            "source": {"kind": "mcp", "server": "fake", "instruction": "a"},
        }
    )
    revision = revision_of(events.get("evs_1"))  # type: ignore[arg-type]
    start = threading.Barrier(2)
    won: list[Any] = []

    def write(text: str) -> None:
        start.wait(timeout=10)
        won.append(events.revise("evs_1", revision=revision, instruction=text))

    threads = [threading.Thread(target=write, args=(text,)) for text in ("x", "y")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert sum(result is not None for result in won) == 1


@pytest.mark.asyncio
async def test_update_keeps_the_arguments_and_names_only_its_own_row(tmp_path: Path) -> None:
    source = _made(tmp_path)
    row = await _owned(source)
    revision = revision_of(_stored(source, row))
    with pytest.raises(Refused) as moved:
        await source.update(
            FIRST,
            BOT,
            row,
            revision,
            "x",
            named=NAMED,
            arguments={"topic": "b"},
            owner=OWNER,
            owner_turn=_yes,
        )
    assert moved.value.code == "unsupported_filter"
    assert (
        await source.update(
            FIRST, BOT, row, revision, "x", named=("fake", "other"), owner=OWNER, owner_turn=_yes
        )
        is None
    )
    await source.close()


@pytest.mark.asyncio
async def test_a_chats_own_row_keeps_its_sessions_rules(tmp_path: Path) -> None:
    """No owner: no turn is asked, as before owners."""
    source = _made(tmp_path)
    held = await source.subscribe(FIRST, CHAT.inbox, *NAMED, {"topic": "a"}, "Look.")
    row = str(held["id"])
    revision = revision_of(_stored(source, row))
    assert await source.update(FIRST, CHAT.inbox, row, revision, "New.", named=NAMED)
    assert await source.cancel(FIRST, CHAT.inbox, row) is True
    await source.close()


def test_an_updated_row_reads_in_a_build_without_update(tmp_path: Path) -> None:
    """Update writes no new column, key or version: only the text and the generation a
    build without it already has."""
    events = LocalEvents(tmp_path / "events.db", _Inbox())
    events.put(
        subscription={
            "id": "evs_1",
            "made_by": FIRST,
            "to": BOT,
            "source": {"kind": "mcp", "server": "fake", "instruction": "a", "owner": OWNER},
        }
    )
    before = events.get("evs_1")
    assert before is not None
    after = events.revise("evs_1", revision=revision_of(before), instruction="b")
    assert after is not None and set(after["source"]) == set(before["source"])
    db = sqlite3.connect(tmp_path / "events.db")
    try:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 1
    finally:
        db.close()


def _turn_slot(**marks: Any) -> tuple[Any, Any]:
    turn = SimpleNamespace(_directive_owner_origin=marks.pop("origin", True))
    for name in ("_turn_provenance_restored", "_agent_started", "_job_wake"):
        setattr(turn, name, marks.pop(name, False))
    ended = marks.pop("done", False)
    task = SimpleNamespace(done=lambda: ended)
    slot = SimpleNamespace(
        task=task,
        running=True,
        _running_turn=turn,
        _turn_owner_sent=marks.pop("owner", True),
        _turn_contributors=(),
        **marks,
    )
    return slot, task


@pytest.mark.parametrize(
    ("marks", "owners"),
    [
        ({}, True),
        # A Shared Crew teammate, session_send, a cron, a loop, a sub-agent or an event
        # wake: the entry never sets the owner mark.
        ({"owner": False, "_turn_teammate_sent": True}, False),
        ({"owner": False}, False),
        # A queued batch with one entry not the owner's (``queue_drain``'s all()).
        ({"origin": False}, False),
        ({"_turn_channel_narrowed": True}, False),
        ({"_turn_foreign_steered": True}, False),
        ({"_turn_channel_origin": True}, False),
        ({"_turn_provenance_restored": True}, False),
        ({"_agent_started": True}, False),
        ({"_job_wake": True}, False),
        ({"_turn_job_wake": True}, False),
        ({"done": True}, False),
    ],
)
def test_only_the_owners_own_running_turn_counts(marks: dict[str, Any], owners: bool) -> None:
    slot, task = _turn_slot(**marks)
    assert owners_own_turn(slot, task) is owners


def test_a_call_whose_turn_was_replaced_is_not_the_owners() -> None:
    slot, task = _turn_slot()
    ask = asker(slot, task)
    assert ask() is True
    slot.task = SimpleNamespace(done=lambda: False)
    assert ask() is False


@pytest.mark.asyncio
async def test_only_a_call_of_the_owners_own_turn_gets_the_owners_answer() -> None:
    """A late call of the turn before comes with the same session: without an open call
    of the running turn that matches it, it is not the owner's."""
    slot, task = _turn_slot()
    looked: list[bool] = []

    async def open_call(found: bool) -> bool:
        looked.append(found)
        return found

    assert (
        await call_asker(slot, task, "subscribe", "subscribe", lambda: open_call(True))
    )() is True
    assert (await call_asker(slot, task, "cancel", "cancel", lambda: open_call(False)))() is False
    assert (await call_asker(slot, task, "list", "list", lambda: open_call(True)))() is False
    other, other_task = _turn_slot(owner=False)
    assert (
        await call_asker(other, other_task, "subscribe", "subscribe", lambda: open_call(True))
    )() is False
    # The tool of another op (an open edit presented as a cancel) is never the owner's.
    assert (await call_asker(slot, task, "cancel", "subscribe", lambda: open_call(True)))() is False
    assert looked == [True, False]


@pytest.mark.asyncio
async def test_the_tool_path_refuses_a_bots_change_outside_the_owners_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bound(monkeypatch)
    source = _made(tmp_path)
    found = McpEvents(source, None, lambda: frozenset({"fake"}), events=source._events)
    state = SimpleNamespace(_mcp_events=found, _slots={}, get_slot={"member-momo": _slot()}.get)
    call = {"op": "subscribe", "to": "bot", "server": "fake", "event": "thing.happened"}
    call.update(arguments={"topic": "a"}, text="Look.")
    said = await answer(state, FIRST, CHAT, call, binding=BINDING)
    assert said.startswith("Refused (not_owner_turn)") and source._events.all_rows() == []
    said = await answer(state, FIRST, CHAT, call, binding=BINDING, owner_turn=_yes)
    assert said.startswith("Subscribed.")
    [row] = source._events.all_rows()
    update = {**call, "id": row["id"], "revision": revision_of(row), "text": "Closer."}
    said = await answer(state, FIRST, CHAT, update, binding=BINDING)
    assert said.startswith("Refused (not_owner_turn)")
    said = await answer(state, FIRST, CHAT, update, binding=BINDING, owner_turn=_yes)
    assert said.startswith("Updated")
    said = await answer(state, FIRST, CHAT, update, binding=BINDING, owner_turn=_yes)
    assert said.startswith("Refused (revision_conflict)")
    # A revision alone is an edit too, never a plain subscribe that overwrites.
    bare = {key: value for key, value in update.items() if key != "id"}
    said = await answer(state, FIRST, CHAT, bare, binding=BINDING, owner_turn=_yes)
    assert said.startswith("Refused (bad_arguments)")
    cancel = {"op": "cancel", "id": row["id"]}
    said = await answer(state, FIRST, CHAT, cancel, binding=BINDING)
    assert said.startswith("Refused (not_owner_turn)") and source._events.get(row["id"])
    said = await answer(state, FIRST, CHAT, cancel, binding=BINDING, owner_turn=_yes)
    assert said.startswith("Cancelled")
    await source.close()


@pytest.mark.asyncio
async def test_a_revision_of_an_ended_row_never_names_the_row_made_again(tmp_path: Path) -> None:
    source = _made(tmp_path)
    row = await _owned(source)
    old = revision_of(_stored(source, row))
    assert await source.cancel(FIRST, BOT, row, owner=OWNER, owner_turn=_yes) is True
    assert await _owned(source, text="Again.") == row
    with pytest.raises(Refused) as stale:
        await source.update(
            FIRST, BOT, row, old, "Old edit.", named=NAMED, owner=OWNER, owner_turn=_yes
        )
    assert stale.value.code == "revision_conflict"
    assert _stored(source, row)["source"]["instruction"] == "Again."
    for bad in ("", "x", "9223372036854775808:1.0", "-1:1.0"):
        assert source._events.revise(row, revision=bad, instruction="x") is None
    await source.close()


@pytest.mark.asyncio
async def test_a_cancel_is_asked_again_under_the_row_lock(tmp_path: Path) -> None:
    source = _made(tmp_path)
    row = await _owned(source)
    asked: list[bool] = []

    def once() -> bool:
        asked.append(True)
        return len(asked) == 1

    with pytest.raises(Refused):
        await source.cancel(FIRST, BOT, row, owner=OWNER, owner_turn=once)
    assert len(asked) == 2 and source._events.get(row) is not None
    await source.close()


@pytest.mark.asyncio
async def test_an_update_asks_the_policy_for_the_rows_server(tmp_path: Path) -> None:
    allowed = [True]

    async def permitted(*args: Any, **kwargs: Any) -> bool:
        return allowed[0]

    source = _source(
        tmp_path, _Inbox(), _AnySession({"fake": _Holder(LISTED)}), permitted=permitted
    )
    row = await _owned(source)
    allowed[0] = False
    with pytest.raises(Refused) as denied:
        await source.update(
            FIRST,
            BOT,
            row,
            revision_of(_stored(source, row)),
            "x",
            named=NAMED,
            owner=OWNER,
            owner_turn=_yes,
        )
    assert denied.value.code == "denied"
    assert _stored(source, row)["source"]["instruction"] == "Look."
    await source.close()


class _Unreachable(_Holder):
    async def list_events(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the server was asked")


@pytest.mark.asyncio
async def test_a_refused_subscribe_asks_no_server(tmp_path: Path) -> None:
    source = _source(tmp_path, _Inbox(), _AnySession({"fake": _Unreachable(LISTED)}))
    with pytest.raises(Refused) as refused:
        await source.subscribe(FIRST, BOT, *NAMED, {"topic": "a"}, "Look.", owner=OWNER)
    assert refused.value.code == "not_owner_turn" and source._events.all_rows() == []
    await source.close()
