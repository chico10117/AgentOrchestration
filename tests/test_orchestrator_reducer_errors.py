import asyncio

from src.agent.registry import AgentRegistry, AgentStatus
from src.orchestrator.engine import OrchestrationEngine


class MutatingFailureRegistry(AgentRegistry):
    def __init__(self, failing_status):
        super().__init__()
        self.failing_status = failing_status

    def update_status(self, agent_id, status):
        if status is self.failing_status:
            self._agents[agent_id]["status"] = status.value
            raise RuntimeError("private token secret should not be persisted")
        return super().update_status(agent_id, status)


def test_reducer_error_rolls_back_partial_mutation_and_sanitizes_record():
    engine = OrchestrationEngine()
    engine.registry = MutatingFailureRegistry(AgentStatus.RUNNING)
    agent_id = engine.registry.register("worker", "worker.processor")
    task = {
        "id": "task-1",
        "target_agent": agent_id,
        "payload": {"secret": "do-not-store"},
    }
    ran = False

    async def should_not_run(agent, task):
        nonlocal ran
        ran = True
        return {"ok": True}

    engine._run_agent_task = should_not_run

    asyncio.run(engine._execute_task(task))

    assert not ran
    assert engine.registry.get(agent_id)["status"] == AgentStatus.PENDING.value

    records = engine.reducer_errors.list(task_id="task-1")
    assert len(records) == 1
    assert records[0]["phase"] == "task_start"
    assert records[0]["previous_status"] == AgentStatus.PENDING.value
    assert records[0]["attempted_status"] == AgentStatus.RUNNING.value
    assert records[0]["decision"] == "rejected"
    assert records[0]["reason"] == "lifecycle transition failed"
    assert "payload" not in records[0]
    assert "do-not-store" not in repr(records[0])
    assert "private token" not in repr(records[0])


def test_reducer_error_preserves_running_state_on_completion_failure():
    engine = OrchestrationEngine()
    engine.registry = MutatingFailureRegistry(AgentStatus.PAUSED)
    agent_id = engine.registry.register("worker", "worker.processor")
    task = {"id": "task-2", "target_agent": agent_id}
    post_execute_called = False

    async def run_agent(agent, task):
        return {"ok": True}

    async def post_execute(task, result):
        nonlocal post_execute_called
        post_execute_called = True

    engine._run_agent_task = run_agent
    engine.register_hook("post_execute", post_execute)

    asyncio.run(engine._execute_task(task))

    assert not post_execute_called
    assert engine.registry.get(agent_id)["status"] == AgentStatus.RUNNING.value

    records = engine.reducer_errors.list(agent_id=agent_id)
    assert len(records) == 1
    assert records[0]["phase"] == "task_complete"
    assert records[0]["previous_status"] == AgentStatus.RUNNING.value
    assert records[0]["attempted_status"] == AgentStatus.PAUSED.value


def test_duplicate_task_attempt_is_rejected_before_state_mutation():
    engine = OrchestrationEngine()
    agent_id = engine.registry.register("worker", "worker.processor")
    task = {"id": "task-3", "target_agent": agent_id, "attempt": 1}

    assert engine._transition_agent_status(
        task,
        agent_id,
        AgentStatus.RUNNING,
        phase="task_start",
    )

    assert not engine._transition_agent_status(
        task,
        agent_id,
        AgentStatus.RUNNING,
        phase="task_start",
    )

    records = engine.reducer_errors.list(task_id="task-3")
    assert len(records) == 1
    assert records[0]["error_type"] == "StaleAttempt"
    assert engine.registry.get(agent_id)["status"] == AgentStatus.RUNNING.value
