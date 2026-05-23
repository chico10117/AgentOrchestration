"""Trace aggregation runtime regression coverage."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from src.agent.trace_runtime import (
    TraceAggregationRuntime,
    TraceAggregationStatus,
    TraceMemoryLimitExceeded,
    TraceOutcomeStore,
    TraceRunTerminated,
)


def test_memory_limit_rejects_before_retaining_oversized_event():
    runtime = TraceAggregationRuntime(max_bytes=70, clock=lambda: 100.0)

    runtime.append_event("run-1", {"span": "small"})

    with pytest.raises(TraceMemoryLimitExceeded) as error:
        runtime.append_event("run-1", {"span": "x" * 200})

    outcome = error.value.outcome
    snapshot = runtime.snapshot("run-1")

    assert outcome.status == TraceAggregationStatus.REJECTED.value
    assert outcome.reason == "memory_limit_exceeded"
    assert outcome.retained_events == 1
    assert outcome.retained_bytes < runtime.max_bytes
    assert snapshot["events"] == []
    assert snapshot["terminal_outcome"] == outcome.to_dict()
    assert runtime.active_run_count() == 0


def test_retry_after_memory_rejection_replays_same_terminal_outcome():
    runtime = TraceAggregationRuntime(max_bytes=40, clock=lambda: 200.0)

    with pytest.raises(TraceMemoryLimitExceeded) as first_error:
        runtime.append_event("run-2", {"span": "x" * 100})

    with pytest.raises(TraceMemoryLimitExceeded) as retry_error:
        runtime.append_event("run-2", {"span": "retry"})

    assert retry_error.value.outcome == first_error.value.outcome
    assert runtime.terminal_counts()["rejected"] == 1


def test_complete_persists_terminal_outcome_before_side_effect():
    store = TraceOutcomeStore()
    runtime = TraceAggregationRuntime(
        max_bytes=200,
        outcome_store=store,
        clock=lambda: 300.0,
    )
    observed = []

    runtime.append_event("run-3", {"step": "collect"})

    def emit(outcome):
        observed.append(store.get("run-3"))
        assert store.get("run-3") == outcome

    outcome = runtime.complete("run-3", emit=emit)
    duplicate = runtime.complete("run-3", emit=emit)

    assert outcome.status == TraceAggregationStatus.COMPLETED.value
    assert duplicate == outcome
    assert observed == [outcome]
    assert runtime.active_run_count() == 0


def test_cancel_records_one_terminal_outcome_and_blocks_later_work():
    runtime = TraceAggregationRuntime(max_bytes=200, clock=lambda: 400.0)

    runtime.append_event("run-4", {"step": "collect"})
    outcome = runtime.cancel("run-4", reason="worker_cancelled")

    with pytest.raises(TraceRunTerminated) as error:
        runtime.append_event("run-4", {"step": "late"})

    assert outcome.status == TraceAggregationStatus.CANCELLED.value
    assert error.value.outcome == outcome
    assert runtime.terminal_counts()["cancelled"] == 1


def test_concurrent_over_budget_attempts_record_single_rejection():
    runtime = TraceAggregationRuntime(max_bytes=50, clock=lambda: 500.0)

    def append_large_event():
        with pytest.raises(TraceMemoryLimitExceeded) as error:
            runtime.append_event("run-5", {"span": "x" * 100})
        return error.value.outcome

    with ThreadPoolExecutor(max_workers=4) as executor:
        outcomes = list(executor.map(lambda _: append_large_event(), range(8)))

    assert len(set(outcomes)) == 1
    assert runtime.terminal_counts()["rejected"] == 1
    assert runtime.active_run_count() == 0


def test_aggregate_success_records_durable_completion():
    runtime = TraceAggregationRuntime(max_bytes=200, clock=lambda: 600.0)

    outcome = runtime.aggregate(
        "run-6",
        [{"span": "start"}, {"span": "finish"}],
    )
    snapshot = runtime.snapshot("run-6")

    assert outcome.status == TraceAggregationStatus.COMPLETED.value
    assert outcome.retained_events == 2
    assert snapshot["terminal_outcome"] == outcome.to_dict()
