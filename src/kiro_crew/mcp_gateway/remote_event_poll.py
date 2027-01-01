"""The poll loop of one remote event row: ``events/poll`` over the server's shared link.

``rfc-mcp-events.md`` §4.3 "Poll" and §12.1, for a remote (Streamable HTTP) server's event
that the server offers by poll only. One loop per row, from the row's own stored cursor:
each answer is read by :func:`~kiro_crew.mcp_gateway.event_poll.poll_page`, as the local
holder reads it, and the next poll carries the page's cursor only once the row stored the
page. So a crash replays the page, and the row's seen ids drop what it had.

A row that owes :data:`~kiro_crew.mcp_gateway.remote_event_holder.OUTBOX_MAX` waits
without asking (a stream cannot be stopped, so a streamed row drops instead). While it
waits the server may drop old events or expire the cursor: an answer that says
``truncated``, or a refusal of the cursor sent, is stored as a gap, so the chat's next wake
says events may have been missed.

Every request goes through the link's one request client, one at a time: a row whose poll
is due waits behind the others' requests, each bounded by ``REQUEST_TIMEOUT_SECS``.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, Optional

from kiro_crew.mcp_gateway.event_holder import POLL_MAX_SECS, REFUSED, STOP, STORED
from kiro_crew.mcp_gateway.event_poll import poll_page, poll_params, report
from kiro_crew.mcp_gateway.remote_held_texts import HELD_FLAG
from kiro_crew.mcp_gateway.resource_holder import HolderPaused, bound_reason

if TYPE_CHECKING:
    from kiro_crew.mcp_gateway.remote_event_holder import RemoteEventHolder

logger = logging.getLogger(__name__)

#: Faults of one request that say the server or the way to it is down, not the subscription.
_DOWN = (ConnectionError, OSError, asyncio.TimeoutError)

__all__ = ["RowPoll"]


class RowPoll:
    """The poll of one row of *holder*: :meth:`run` until the row ends or is removed."""

    def __init__(
        self,
        holder: "RemoteEventHolder",
        row_id: str,
        name: str,
        arguments: dict[str, Any],
        cursor: Optional[str],
        first: asyncio.Event,
    ) -> None:
        self._holder = holder
        self.row_id = row_id
        self.name = name
        self.arguments = arguments
        #: The stored cursor the next poll carries (moved by ``poll_page`` once stored).
        self.cursor = cursor
        #: The row's answer event: set once its first page was stored, or refused.
        self.first = first
        #: Temporary errors in a row (``poll_page`` doubles the wait by them).
        self.failures = 0
        #: Whether the row now waits for room, said once per wait.
        self._full = False
        self._down = 0

    # -- the loop -------------------------------------------------------------

    async def run(self) -> None:
        holder = self._holder
        owner = holder._owner
        pages = 0
        while holder.polls(self.row_id, self):
            try:
                wait = await self._once(pages)
            except asyncio.CancelledError:
                raise
            except HolderPaused as exc:
                # Signed out, or its entry gone: the link pauses the holder and its rows say
                # why; a revive starts this row again from its stored cursor.
                await report(self._listener, [self.row_id], bound_reason(str(exc) or "paused"))
                return
            except _DOWN as exc:
                self._down += 1
                why = f"{holder.server!r} did not answer events/poll: {type(exc).__name__}"
                await report(self._listener, [self.row_id], bound_reason(why))
                wait = min(owner.poll_min * 2 ** min(self._down - 1, 5), POLL_MAX_SECS)
            except Exception as exc:  # noqa: BLE001 - a bad page or a store fault, this row only
                logger.warning("events: a poll of %s failed", self.row_id, exc_info=True)
                await report(self._listener, [self.row_id], bound_reason(f"events/poll: {exc!r}"))
                wait = owner.poll_min
            else:
                self._down = 0
            if wait is None:
                holder.poll_ended(self.row_id, self)
                return
            pages = pages + 1 if wait == 0 else 0
            if wait:
                await owner.poll_sleep(wait)

    async def _once(self, pages: int) -> Optional[float]:
        """One request: how long to wait before the next, or None to stop."""
        holder = self._holder
        source = holder._source
        poll_min = holder._owner.poll_min
        if not await source.may_poll(self.row_id):
            return poll_min  # no yes from the policy or the row: asked again
        if await holder.full(self.row_id):
            if not self._full:
                self._full = True
                await report(
                    self._listener,
                    [self.row_id],
                    "waits: the chat has not taken the events it was sent; the server is "
                    "asked again once it has",
                )
            return poll_min
        self._full = False
        link = holder._link()
        member = holder._res
        if link is None or member is None or not link.is_live:
            raise HolderPaused("the remote holder has no live session")
        reply = await link._request_fresh_on_401(
            "events/poll",
            poll_params(self.name, self.arguments, self.cursor),
            still_wanted=lambda: not link._left(member),
        )
        return await poll_page(
            reply, self._listener, self.row_id, self, pages, poll_min, server=holder.server
        )

    # -- what poll_page tells (``EventListener`` for one row) -----------------

    @property
    def _listener(self) -> "_RowListener":
        return _RowListener(self)


class _RowListener:
    """The row's listener as ``poll_page`` calls it: the MCP source, with each polled
    event held as a streamed remote event is, and a refused cursor read as a gap."""

    def __init__(self, poll: RowPoll) -> None:
        self._poll = poll
        self._holder = poll._holder
        self._source = poll._holder._source

    async def on_page(
        self, row_id: str, events: list[dict[str, Any]], cursor: Optional[str], truncated: bool
    ) -> str:
        stored = await asyncio.to_thread(self._source._events.get, row_id)
        if stored is None:
            return STOP
        if events:
            # Held whatever the switches say when it is sent, and by its own flag too.
            await self._holder._marked(row_id, float(stored["created"]))
            events = [{**e, HELD_FLAG: True} for e in events]
        answer: str = await self._source.on_page(row_id, events, cursor, truncated)
        return answer

    async def on_error(
        self, row_id: str, reason: str, kind: str, provider: str = "", provider_reason: str = ""
    ) -> bool:
        poll = self._poll
        if kind == REFUSED and poll.cursor is not None and await self._accepted(row_id):
            # The cursor sent is refused (expired while the row waited, say): the row keeps
            # a gap, and the next poll starts from now. A refusal that is not about the
            # cursor comes again with none, and is then the server's answer as usual.
            answer = await self._source.on_page(row_id, [], None, True)
            if answer == STORED:
                poll.cursor = None
            return answer == STOP
        ended: bool = await self._source.on_error(row_id, reason, kind, provider, provider_reason)
        return ended

    async def on_trouble(self, row_ids: list[str], reason: str) -> None:
        await self._source.on_trouble(row_ids, reason)

    async def _accepted(self, row_id: str) -> bool:
        stored = await asyncio.to_thread(self._source._events.get, row_id)
        return stored is not None and bool(stored["state"].get("accepted"))
