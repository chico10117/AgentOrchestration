from src.orchestrator.events import EventDispatcher
from src.orchestrator.engine import OrchestrationEngine


def run_event(revision, event_type, run_id="run-1", attempt=1, **extra):
    event = {
        "run_id": run_id,
        "attempt": attempt,
        "revision": revision,
        "type": event_type,
    }
    event.update(extra)
    return event


def test_accepts_ordered_lifecycle_events():
    dispatcher = EventDispatcher()

    created = dispatcher.dispatch(run_event(0, "run.created"))
    started = dispatcher.dispatch(run_event(1, "run.started"))
    completed = dispatcher.dispatch(run_event(2, "run.completed"))

    assert created.accepted
    assert started.accepted
    assert completed.accepted
    assert dispatcher.state_for("run-1")["state"] == "completed"
    assert dispatcher.state_for("run-1")["revision"] == 2


def test_quarantines_unknown_event_without_mutating_state():
    dispatcher = EventDispatcher()
    dispatcher.dispatch(run_event(0, "run.created"))
    dispatcher.dispatch(run_event(1, "run.started"))

    result = dispatcher.dispatch(run_event(
        2,
        "run.archived.by.newer.release",
        payload={"secret": "runtime-payload"},
    ))

    assert not result.accepted
    assert result.decision == "unknown_event_type"
    assert dispatcher.state_for("run-1")["state"] == "running"
    assert dispatcher.state_for("run-1")["revision"] == 1
    assert "payload" not in dispatcher.audit_log()[-1]
    assert "secret" not in str(dispatcher.audit_log()[-1])


def test_rejects_stale_revision_from_old_rolling_release():
    dispatcher = EventDispatcher()
    dispatcher.dispatch(run_event(0, "run.created"))
    dispatcher.dispatch(run_event(1, "run.started"))

    result = dispatcher.dispatch(run_event(1, "run.completed"))

    assert not result.accepted
    assert result.decision == "stale_revision"
    assert dispatcher.state_for("run-1")["state"] == "running"


def test_rejects_attempt_mismatch_without_stealing_run():
    dispatcher = EventDispatcher()
    dispatcher.dispatch(run_event(0, "run.created", attempt=3))
    dispatcher.dispatch(run_event(1, "run.started", attempt=3))

    result = dispatcher.dispatch(run_event(2, "run.completed", attempt=2))

    assert not result.accepted
    assert result.decision == "attempt_mismatch"
    assert dispatcher.state_for("run-1")["attempt"] == 3
    assert dispatcher.state_for("run-1")["state"] == "running"


def test_defers_future_revision_gap_without_partial_commit():
    dispatcher = EventDispatcher()
    dispatcher.dispatch(run_event(0, "run.created"))

    result = dispatcher.dispatch(run_event(4, "run.started"))

    assert not result.accepted
    assert result.decision == "future_revision_deferred"
    assert dispatcher.state_for("run-1")["state"] == "pending"
    assert dispatcher.state_for("run-1")["revision"] == 0


def test_terminal_state_rejects_late_transitions():
    dispatcher = EventDispatcher()
    dispatcher.dispatch(run_event(0, "run.created"))
    dispatcher.dispatch(run_event(1, "run.started"))
    dispatcher.dispatch(run_event(2, "run.completed"))

    result = dispatcher.dispatch(run_event(3, "run.failed"))

    assert not result.accepted
    assert result.decision == "terminal_state"
    assert dispatcher.state_for("run-1")["state"] == "completed"


def test_engine_uses_guarded_dispatcher():
    engine = OrchestrationEngine()

    accepted = engine.dispatch_event(
        run_event(0, "run.created", run_id="run-engine"),
    )
    rejected = engine.dispatch_event(run_event(
        1,
        "run.replayed.from.unknown.release",
        run_id="run-engine",
        payload={"private": "omit-me"},
    ))

    assert accepted.accepted
    assert not rejected.accepted
    assert rejected.decision == "unknown_event_type"
    assert engine.events.state_for("run-engine")["state"] == "pending"
    assert "payload" not in engine.events.audit_log()[-1]
