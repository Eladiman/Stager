"""Cache tests: what each kind of ingest result does to a habitat's entry."""
from stager.domain import NOTHING_OPEN, OpenState, Position, Verdict
from stager.persistence import IngestResult, PartFailure
from stager.pipeline import OpenStateCache

V1 = OpenState(1, NOTHING_OPEN)
V2 = OpenState(2, NOTHING_OPEN)


def written(open_state: OpenState) -> IngestResult:
    return IngestResult(Position(Verdict.IN_ORDER), open_state, changes=0, failures=())


def skipped(verdict: Verdict) -> IngestResult:
    return IngestResult(Position(verdict), None, changes=0, failures=())


def events_failed() -> IngestResult:
    return IngestResult(None, None, changes=0, failures=(PartFailure("events", "CheckViolationError: …"),))


def test_empty_cache_has_nothing():
    assert OpenStateCache().get("habitat_01") is None


def test_keeps_the_newest_committed_state():
    cache = OpenStateCache()
    cache.record("habitat_01", written(V1))
    cache.record("habitat_01", written(V2))
    assert cache.get("habitat_01") == V2


def test_late_and_duplicate_keep_the_entry():
    cache = OpenStateCache()
    cache.record("habitat_01", written(V1))
    cache.record("habitat_01", skipped(Verdict.LATE))
    cache.record("habitat_01", skipped(Verdict.DUPLICATE))
    assert cache.get("habitat_01") == V1


def test_failed_events_part_forgets_the_entry():
    cache = OpenStateCache()
    cache.record("habitat_01", written(V1))
    cache.record("habitat_01", events_failed())
    assert cache.get("habitat_01") is None


def test_failed_time_series_part_keeps_the_new_state():
    cache = OpenStateCache()
    result = IngestResult(Position(Verdict.IN_ORDER), V2, changes=0, failures=(PartFailure("crafts", "…"),))
    cache.record("habitat_01", result)
    assert cache.get("habitat_01") == V2


def test_forget():
    cache = OpenStateCache()
    cache.record("habitat_01", written(V1))
    cache.forget("habitat_01")
    cache.forget("habitat_09")  # unknown habitats are fine
    assert (cache.get("habitat_01"), len(cache)) == (None, 0)


def test_habitats_are_independent():
    cache = OpenStateCache()
    cache.record("habitat_01", written(V1))
    cache.record("habitat_02", written(V2))
    cache.forget("habitat_01")
    assert (cache.get("habitat_01"), cache.get("habitat_02"), len(cache)) == (None, V2, 1)
