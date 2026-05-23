from src.orchestrator.workflow import (
    StepStatus,
    Workflow,
    WorkflowDependencyError,
    WorkflowManager,
    WorkflowStep,
)


def test_add_step_rejects_unknown_dependency():
    workflow = Workflow("invalid")
    join = WorkflowStep("join", lambda: "unused", dependencies=["missing"])

    try:
        workflow.add_step(join)
    except WorkflowDependencyError:
        pass
    else:
        raise AssertionError("unknown dependency was accepted")


def test_fan_in_join_preserves_failed_dependency_state():
    manager = WorkflowManager()
    workflow = manager.create_workflow("fan-in")
    left = WorkflowStep("left", lambda: "ok")
    right = WorkflowStep("right", lambda: "already failed")
    workflow.add_step(left).add_step(right)

    left.status = StepStatus.COMPLETED
    right.status = StepStatus.FAILED
    join_ran = {"value": False}
    join = WorkflowStep(
        "join",
        lambda: join_ran.update(value=True),
        dependencies=[left.id, right.id],
    )
    workflow.add_step(join)

    assert not manager.execute_workflow(workflow.id)
    assert left.status == StepStatus.COMPLETED
    assert right.status == StepStatus.FAILED
    assert join.status == StepStatus.SKIPPED
    assert join.error == "dependency failed"
    assert not join_ran["value"]
    assert workflow.audit_records[-1]["decision"] == "reject_failed_dependency"
    assert workflow.audit_records[-1]["failed_dependencies"] == [right.id]


def test_fan_in_join_defers_when_dependency_is_not_ready():
    manager = WorkflowManager()
    workflow = manager.create_workflow("fan-in-waiting")
    left = WorkflowStep("left", lambda: "ok")
    right = WorkflowStep("right", lambda: "not yet")
    workflow.add_step(left).add_step(right)

    left.status = StepStatus.COMPLETED
    right.status = StepStatus.RUNNING
    join = WorkflowStep(
        "join",
        lambda: "must not run",
        dependencies=[left.id, right.id],
    )
    workflow.add_step(join)

    assert not manager.execute_workflow(workflow.id)
    assert right.status == StepStatus.RUNNING
    assert join.status == StepStatus.PENDING
    assert workflow.audit_records[-1]["decision"] == (
        "defer_dependency_not_ready"
    )
    assert workflow.audit_records[-1]["waiting_dependencies"] == [right.id]
