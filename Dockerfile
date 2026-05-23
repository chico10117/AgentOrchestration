FROM python:3.11-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src/ src/

RUN pip install --no-cache-dir .

FROM base AS scheduler
LABEL org.opencontainers.image.title="agent-orchestrator-scheduler"
CMD ["python", "-c", "from src.orchestrator.scheduler import TaskScheduler; TaskScheduler(); print('scheduler ready')"]

FROM base AS executor
LABEL org.opencontainers.image.title="agent-orchestrator-executor"
CMD ["python", "-c", "from src.agent.executor import AgentExecutor; AgentExecutor(); print('executor ready')"]

FROM base AS sidecar
LABEL org.opencontainers.image.title="agent-orchestrator-sidecar"
CMD ["python", "-c", "from src.common.metrics import MetricsCollector; MetricsCollector(); print('sidecar ready')"]
