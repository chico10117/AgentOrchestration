import signal

import pytest

from src.agent.runtime import AgentRuntime, RuntimeState


class FakeProcess:
    def __init__(self):
        self.signals = []
        self.killed = False
        self.waited = []

    def poll(self):
        return None

    def send_signal(self, sig):
        self.signals.append(sig)

    def wait(self, timeout=None):
        self.waited.append(timeout)
        return 0

    def kill(self):
        self.killed = True


def test_stop_rejects_negative_timeout_before_signal():
    runtime = AgentRuntime()
    process = FakeProcess()
    runtime._processes["agent-1"] = process
    runtime._states["agent-1"] = RuntimeState.RUNNING

    with pytest.raises(ValueError, match="timeout must be positive"):
        runtime.stop("agent-1", timeout=-1)

    assert process.signals == []
    assert process.waited == []
    assert not process.killed
    assert runtime.get_state("agent-1") == RuntimeState.RUNNING


def test_stop_rejects_zero_timeout_before_signal():
    runtime = AgentRuntime()
    process = FakeProcess()
    runtime._processes["agent-1"] = process
    runtime._states["agent-1"] = RuntimeState.RUNNING

    with pytest.raises(ValueError, match="timeout must be positive"):
        runtime.stop("agent-1", timeout=0)

    assert process.signals == []
    assert process.waited == []
    assert not process.killed
    assert runtime.get_state("agent-1") == RuntimeState.RUNNING


def test_stop_sends_sigterm_after_positive_timeout_validation():
    runtime = AgentRuntime()
    process = FakeProcess()
    runtime._processes["agent-1"] = process
    runtime._states["agent-1"] = RuntimeState.RUNNING

    assert runtime.stop("agent-1", timeout=2)

    assert process.signals == [signal.SIGTERM]
    assert process.waited == [2]
    assert not process.killed
    assert runtime.get_state("agent-1") == RuntimeState.STOPPED
