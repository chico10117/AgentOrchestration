"""Agent Registry — Manages agent lifecycle and metadata."""

import hashlib
import json
import time
import uuid
from enum import Enum
from typing import Any, Dict, List, Optional


class AgentStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    FAILED = "failed"
    TERMINATED = "terminated"


class CapabilityContractError(ValueError):
    """Raised when a capability contract update would break schema safety."""


class AgentRegistry:
    def __init__(self, storage_backend: str = "memory"):
        self.storage_backend = storage_backend
        self._agents: Dict[str, Dict[str, Any]] = {}
        self._index: Dict[str, List[str]] = {}
        self._capability_contracts: Dict[str, Dict[str, Any]] = {}
        self._schema_cache: Dict[str, Dict[str, Any]] = {}
        self._schema_decisions: List[Dict[str, Any]] = []

    def register(
        self,
        name: str,
        agent_type: str,
        config: Optional[Dict] = None,
    ) -> str:
        agent_id = str(uuid.uuid4())
        timestamp = time.time()
        config = config or {}
        contract = self._initial_contract(agent_type, config)

        self._agents[agent_id] = {
            "id": agent_id,
            "name": name,
            "type": agent_type,
            "status": AgentStatus.PENDING.value,
            "config": config,
            "created_at": timestamp,
            "updated_at": timestamp,
            "version": "1.0.0",
            "metrics": {"tasks_completed": 0, "errors": 0, "uptime": 0},
        }
        self._capability_contracts[agent_id] = contract
        self._cache_schema(
            agent_id,
            config.get("schema", {}),
            contract,
            reason="registered",
        )
        group = agent_type.split(".")[0]
        if group not in self._index:
            self._index[group] = []
        self._index[group].append(agent_id)
        return agent_id

    def get(self, agent_id: str) -> Optional[Dict[str, Any]]:
        return self._agents.get(agent_id)

    def list(
        self,
        status: Optional[AgentStatus] = None,
        group: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        agents = self._agents.values()
        if status:
            agents = [a for a in agents if a["status"] == status.value]
        if group:
            agent_ids = self._index.get(group, [])
            agents = [a for a in agents if a["id"] in agent_ids]
        return list(agents)

    def update_status(self, agent_id: str, status: AgentStatus) -> bool:
        if agent_id not in self._agents:
            return False
        self._agents[agent_id]["status"] = status.value
        self._agents[agent_id]["updated_at"] = time.time()
        return True

    def delete(self, agent_id: str) -> bool:
        if agent_id not in self._agents:
            return False
        agent = self._agents.pop(agent_id)
        self._capability_contracts.pop(agent_id, None)
        self._schema_cache.pop(agent_id, None)
        group = agent["type"].split(".")[0]
        if group in self._index and agent_id in self._index[group]:
            self._index[group].remove(agent_id)
        return True

    def count(self) -> int:
        return len(self._agents)

    def get_schema(self, agent_id: str) -> Optional[Dict[str, Any]]:
        contract = self._capability_contracts.get(agent_id)
        cached = self._schema_cache.get(agent_id)
        if not contract or not cached:
            return None

        current_hash = self._contract_hash(contract)
        if cached["contract_hash"] != current_hash:
            self._schema_cache.pop(agent_id, None)
            self._record_schema_decision(
                agent_id,
                "reject_stale_schema",
                "capability contract hash changed",
                accepted=False,
                old_hash=cached["contract_hash"],
                new_hash=current_hash,
            )
            return None
        return dict(cached["schema"])

    def update_capability_contract(
        self,
        agent_id: str,
        contract: Dict[str, Any],
        schema: Optional[Dict[str, Any]] = None,
    ) -> bool:
        agent = self._agents.get(agent_id)
        if not agent:
            return False

        previous = self._capability_contracts[agent_id]
        self._validate_contract_change(agent_id, previous, contract)
        previous_hash = self._contract_hash(previous)
        new_hash = self._contract_hash(contract)

        self._capability_contracts[agent_id] = dict(contract)
        agent["config"]["capability_contract"] = dict(contract)
        agent["updated_at"] = time.time()

        if previous_hash != new_hash:
            self._schema_cache.pop(agent_id, None)
            self._record_schema_decision(
                agent_id,
                "invalidate_schema",
                "capability contract changed",
                accepted=True,
                old_hash=previous_hash,
                new_hash=new_hash,
            )
        if schema is not None:
            self._cache_schema(
                agent_id,
                schema,
                contract,
                reason="schema_refreshed",
            )
        return True

    def schema_decisions(self) -> List[Dict[str, Any]]:
        return [dict(decision) for decision in self._schema_decisions]

    def _initial_contract(
        self,
        agent_type: str,
        config: Dict[str, Any],
    ) -> Dict[str, Any]:
        contract = dict(config.get("capability_contract") or {})
        if not contract:
            contract = {
                "name": agent_type,
                "version": config.get("version", "1.0.0"),
                "required_fields": [],
            }
        return contract

    def _cache_schema(
        self,
        agent_id: str,
        schema: Dict[str, Any],
        contract: Dict[str, Any],
        reason: str,
    ) -> None:
        self._schema_cache[agent_id] = {
            "contract_hash": self._contract_hash(contract),
            "schema": dict(schema),
        }
        self._record_schema_decision(
            agent_id,
            "cache_schema",
            reason,
            accepted=True,
            new_hash=self._contract_hash(contract),
        )

    def _validate_contract_change(
        self,
        agent_id: str,
        previous: Dict[str, Any],
        updated: Dict[str, Any],
    ) -> None:
        if previous.get("name") != updated.get("name"):
            self._record_schema_decision(
                agent_id,
                "reject_contract",
                "capability contract name changed",
                accepted=False,
            )
            raise CapabilityContractError(
                "capability contract name cannot change"
            )

        if self._version_tuple(updated) < self._version_tuple(previous):
            self._record_schema_decision(
                agent_id,
                "reject_contract",
                "capability contract version regressed",
                accepted=False,
            )
            raise CapabilityContractError(
                "capability contract version cannot regress"
            )

        previous_required = self._required_fields(previous)
        updated_required = self._required_fields(updated)
        removed = previous_required - updated_required
        if removed:
            self._record_schema_decision(
                agent_id,
                "reject_contract",
                "capability contract removed required fields",
                accepted=False,
            )
            raise CapabilityContractError("required fields cannot be removed")

    def _record_schema_decision(
        self,
        agent_id: str,
        action: str,
        reason: str,
        accepted: bool,
        old_hash: Optional[str] = None,
        new_hash: Optional[str] = None,
    ) -> None:
        self._schema_decisions.append(
            {
                "agent_id": agent_id,
                "action": action,
                "reason": reason,
                "accepted": accepted,
                "old_hash": old_hash,
                "new_hash": new_hash,
                "timestamp": time.time(),
            }
        )

    @staticmethod
    def _contract_hash(contract: Dict[str, Any]) -> str:
        payload = json.dumps(contract, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _version_tuple(contract: Dict[str, Any]) -> tuple:
        version = str(contract.get("version", "0"))
        parts = []
        for part in version.split("."):
            number = "".join(ch for ch in part if ch.isdigit())
            parts.append(int(number or "0"))
        return tuple(parts)

    @staticmethod
    def _required_fields(contract: Dict[str, Any]) -> set:
        return set(
            contract.get("required_fields")
            or contract.get("required")
            or []
        )

# 2019-01-29T11:24:49 update

# 2019-04-09T13:38:38 update

# 2019-04-11T11:24:12 update

# 2019-06-26T17:03:48 update

# 2019-07-03T14:55:48 update

# 2019-07-18T18:18:47 update

# 2019-11-05T11:27:19 update

# 2019-11-20T11:35:05 update

# 2019-11-23T15:28:54 update

# 2020-03-13T09:23:07 update

# 2020-03-30T19:31:18 update

# 2020-04-22T15:03:30 update

# 2020-07-21T10:00:48 update

# 2020-09-10T09:02:08 update

# 2020-09-10T13:39:12 update

# 2020-09-22T16:27:52 update

# 2020-10-15T10:33:14 update

# 2021-05-13T11:15:56 update

# 2021-07-07T14:57:13 update

# 2021-07-13T15:15:19 update

# 2021-07-27T10:18:16 update

# 2022-03-11T15:24:11 update

# 2022-09-22T13:24:20 update

# 2022-11-01T12:20:40 update

# 2023-01-30T12:32:27 update

# 2023-03-10T09:43:50 update

# 2023-05-10T14:28:01 update

# 2023-05-11T20:04:46 update

# 2023-05-30T17:00:59 update

# 2023-07-13T17:54:32 update

# 2023-07-20T19:04:20 update

# 2023-07-31T17:00:02 update

# 2023-09-05T19:42:07 update

# 2024-01-02T10:29:47 update

# 2024-09-17T12:45:29 update

# 2024-09-17T11:51:01 update

# 2024-11-06T18:20:15 update

# 2025-01-12T15:13:14 update

# 2025-01-14T20:24:39 update

# 2025-03-26T20:21:27 update

# 2025-04-10T18:27:06 update

# 2025-06-19T20:34:58 update

# 2025-06-21T20:23:53 update

# 2025-06-24T20:30:30 update

# 2025-07-03T13:28:03 update

# 2025-07-24T17:42:21 update

# 2025-08-19T17:42:23 update

# 2025-08-21T11:06:52 update

# 2025-10-24T09:10:08 update

# 2025-12-18T19:34:38 update

# 2026-02-06T11:22:22 update

# 2026-02-13T15:42:04 update

# 2026-04-10T08:16:30 update

# 2026-04-29T18:16:11 update
