"""Birth records for script-created background chats, inside the gateway's protected vouch directory."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from kiro_crew._durable_vouch import DURABLE_VOUCH_DIR_NAME
from kiro_crew.atomic_write import atomic_write
from kiro_crew.config.paths import data_home
from kiro_crew.history_files import transcript_stem
from kiro_crew.owner_only_files import mkdirs_owner_only

if TYPE_CHECKING:
    from kiro_crew.history import ConversationLog


def _birth_record(key: str) -> Path:
    # Use the transcript's spelling so both files follow the volume's case rules.
    return data_home() / DURABLE_VOUCH_DIR_NAME / "background" / f"{transcript_stem(key)}.birth"


def recorded(key: str, created: object) -> bool:
    """Whether this transcript and its birth time match the gateway's protected record."""
    if not key or not isinstance(created, str) or not created:
        return False
    try:
        return _birth_record(key).read_text(encoding="utf-8") == created
    except (OSError, UnicodeError):
        return False


def persist_birth(log: ConversationLog, key: str, line: dict) -> bool:
    """Publish the protected birth and transcript together under the transcript lock."""
    with log._locked(key):
        if log.has_log(key):
            return False
        record = _birth_record(key)
        mkdirs_owner_only(record.parent)
        atomic_write(record, line["created_at"], fsync=True)
        saved = False
        try:
            saved = log.update_metadata_if(key, line, lambda meta: not meta, require_write=True)
            return saved
        finally:
            if not saved:
                record.unlink(missing_ok=True)


def forget_birth(key: str) -> None:
    try:
        _birth_record(key).unlink(missing_ok=True)
    except OSError:
        logging.getLogger(__name__).warning(
            "Could not retire background birth for %r", key, exc_info=True
        )
