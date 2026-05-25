from src.cli.main import cli


class RecordingDeployBackend:
    def __init__(self):
        self.manifest = None

    def deploy(self, manifest):
        self.manifest = manifest


class FailingDeployBackend:
    def deploy(self, manifest):
        raise ConnectionError("orchestrator unavailable")


def test_deploy_success_returns_zero_and_calls_backend(capsys):
    backend = RecordingDeployBackend()

    exit_code = cli(["deploy", "agent.yaml"], deploy_backend=backend)

    captured = capsys.readouterr()
    assert exit_code == 0
    assert backend.manifest == "agent.yaml"
    assert "Deploying agent from manifest: agent.yaml" in captured.out
    assert captured.err == ""


def test_deploy_backend_failure_returns_nonzero(capsys):
    exit_code = cli(
        ["deploy", "agent.yaml"],
        deploy_backend=FailingDeployBackend(),
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "Deploy failed: orchestrator unavailable" in captured.err


def test_missing_command_returns_one(capsys):
    exit_code = cli([])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "Agent Orchestrator CLI" in captured.out
