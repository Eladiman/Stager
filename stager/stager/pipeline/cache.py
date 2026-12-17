"""Each habitat's open state as last committed by this pod: a shortcut, not the truth.

The database is the truth. An entry is used only while its version equals the habitat's
`state_version` (the repository checks), so an outdated or missing entry only costs a reload.
"""
from __future__ import annotations

from stager.domain import OpenState
from stager.persistence import IngestResult


class OpenStateCache:
    def __init__(self) -> None:
        self._entries: dict[str, OpenState] = {}

    def get(self, habitat_id: str) -> OpenState | None:
        return self._entries.get(habitat_id)

    def record(self, habitat_id: str, result: IngestResult) -> None:
        """Apply a committed result: keep the new open state, or forget it after a failed events part."""
        if result.events_failed:
            self.forget(habitat_id)
        elif result.open_state is not None:
            self._entries[habitat_id] = result.open_state

    def forget(self, habitat_id: str) -> None:
        """Drop a habitat, e.g. when its partition moves to another pod (step 6) or it goes stale (step 7)."""
        self._entries.pop(habitat_id, None)

    def __len__(self) -> int:
        return len(self._entries)
