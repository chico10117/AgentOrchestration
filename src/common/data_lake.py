"""Data lake ingestion controls."""

from dataclasses import dataclass
from time import time
from typing import Any, Dict, Iterable, List, Mapping, Set
from uuid import uuid4


class DataLakePolicyError(ValueError):
    """Raised when a data lake write violates governance policy."""


@dataclass(frozen=True)
class DestinationPolicy:
    name: str
    allowed_data_classes: Set[str]

    @classmethod
    def from_classes(
        cls,
        name: str,
        data_classes: Iterable[str],
    ) -> "DestinationPolicy":
        allowed = {
            value.strip()
            for value in data_classes
            if value and value.strip()
        }
        if not allowed:
            raise DataLakePolicyError(
                f"Destination {name!r} must allow at least one data class"
            )
        return cls(name=name, allowed_data_classes=allowed)


class DataLakeIngestionPipeline:
    """Validates data lake write manifests before accepting data."""

    REQUIRED_FIELDS = ("purpose", "data_class", "owner", "destination")

    def __init__(self, destination_policies: Mapping[str, Iterable[str]]):
        self._policies: Dict[str, DestinationPolicy] = {
            name: DestinationPolicy.from_classes(name, classes)
            for name, classes in destination_policies.items()
        }
        self._audit_records: List[Dict[str, Any]] = []

    def ingest(
        self,
        manifest: Mapping[str, Any],
        payload: Any,
    ) -> Dict[str, Any]:
        normalized = self._validate_manifest(manifest)
        record = {
            "write_id": str(uuid4()),
            "accepted_at": time(),
            "purpose": normalized["purpose"],
            "data_class": normalized["data_class"],
            "owner": normalized["owner"],
            "destination": normalized["destination"],
            "record_count": self._record_count(payload),
        }
        self._audit_records.append(record)
        return record.copy()

    def audit_report(self) -> Dict[str, Any]:
        writes = [record.copy() for record in self._audit_records]
        return {
            "writes": writes,
            "by_purpose": self._count_by("purpose"),
            "by_owner": self._count_by("owner"),
        }

    def _validate_manifest(
        self,
        manifest: Mapping[str, Any],
    ) -> Dict[str, str]:
        normalized: Dict[str, str] = {}
        for field in self.REQUIRED_FIELDS:
            value = manifest.get(field)
            if not isinstance(value, str) or not value.strip():
                raise DataLakePolicyError(f"Data lake write requires {field}")
            normalized[field] = value.strip()

        policy = self._policies.get(normalized["destination"])
        if policy is None:
            destination = normalized["destination"]
            raise DataLakePolicyError(
                f"Destination {destination!r} is not approved "
                "for data lake writes"
            )
        if normalized["data_class"] not in policy.allowed_data_classes:
            destination = normalized["destination"]
            data_class = normalized["data_class"]
            raise DataLakePolicyError(
                f"Destination {destination!r} does not allow "
                f"data class {data_class!r}"
            )
        return normalized

    def _count_by(self, field: str) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for record in self._audit_records:
            key = record[field]
            counts[key] = counts.get(key, 0) + 1
        return counts

    @staticmethod
    def _record_count(payload: Any) -> int:
        if isinstance(payload, list):
            return len(payload)
        return 1
