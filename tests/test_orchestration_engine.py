import asyncio

from src.agent import AgentStatus
from src.orchestrator.engine import OrchestrationEngine


def test_concurrent_resume_dispatches_paused_agent_once():
    async def scenario():
        engine = OrchestrationEngine()
        agent_id = engine.registry.register("worker", "worker.processor")
        engine.registry.update_status(agent_id, AgentStatus.PAUSED)

        started = asyncio.Event()
        release = asyncio.Event()
        dispatched = []
        errors = []

        async def fake_run(agent, task):
            dispatched.append(task["id"])
            started.set()
            await release.wait()
            return {"ok": True}

        async def capture_error(task, error):
            errors.append((task["id"], str(error)))

        engine._run_agent_task = fake_run
        engine.register_hook("on_error", capture_error)

        first = asyncio.create_task(
            engine._execute_task({"id": "first", "target_agent": agent_id})
        )
        await started.wait()
        second = asyncio.create_task(
            engine._execute_task({"id": "second", "target_agent": agent_id})
        )
        await asyncio.sleep(0)
        release.set()
        await asyncio.gather(first, second)

        agent = engine.registry.get(agent_id)
        audit = engine.registry.transition_audit()

        assert dispatched == ["first"]
        assert agent["status"] == "paused"
        assert errors == [("second", f"Agent {agent_id} is not resumable")]
        assert any(
            entry["accepted"] is False
            and entry["reason"] == "resume_task:second"
            and entry["from_status"] == "running"
            for entry in audit
        )

    asyncio.run(scenario())
