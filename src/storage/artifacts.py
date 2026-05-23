"""Digest-aware reads for cross-region replicated artifacts."""

import hashlib
import time
from dataclasses import dataclass, field
from typing import Callable, Mapping, Optional, Sequence


@dataclass(frozen=True)
class ArtifactMetadata:
    artifact_id: str
    digest: str
    primary_region: str
    replicated_regions: Sequence[str] = field(default_factory=tuple)
    state: str = "available"


class ArtifactMissingError(FileNotFoundError):
    def __init__(
        self,
        artifact_id: str,
        region_checked: str,
        metadata_state: str,
        digest: Optional[str],
        attempts: int,
    ):
        self.artifact_id = artifact_id
        self.region_checked = region_checked
        self.metadata_state = metadata_state
        self.digest = digest
        self.attempts = attempts
        super().__init__(
            "Artifact "
            f"{artifact_id} missing in region {region_checked}; "
            f"metadata_state={metadata_state}; digest={digest}; "
            f"attempts={attempts}"
        )


class ArtifactConsistencyError(ValueError):
    def __init__(
        self,
        artifact_id: str,
        region_checked: str,
        expected_digest: str,
        actual_digest: str,
    ):
        self.artifact_id = artifact_id
        self.region_checked = region_checked
        self.expected_digest = expected_digest
        self.actual_digest = actual_digest
        super().__init__(
            "Artifact "
            f"{artifact_id} in region {region_checked} has digest "
            f"{actual_digest}, expected {expected_digest}"
        )


class InMemoryArtifactBucket:
    def __init__(self, objects: Optional[Mapping[str, bytes]] = None):
        self._objects = dict(objects or {})

    def write(self, artifact_id: str, data: bytes) -> None:
        self._objects[artifact_id] = data

    def read(self, artifact_id: str) -> Optional[bytes]:
        return self._objects.get(artifact_id)


class ReplicatedArtifactReader:
    def __init__(
        self,
        buckets: Mapping[str, InMemoryArtifactBucket],
        metadata: Mapping[str, ArtifactMetadata],
        replication_window_seconds: float = 5.0,
        retry_interval_seconds: float = 0.1,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self._buckets = dict(buckets)
        self._metadata = dict(metadata)
        self.replication_window_seconds = replication_window_seconds
        self.retry_interval_seconds = retry_interval_seconds
        self._clock = clock
        self._sleep = sleep

    def read(
        self,
        artifact_id: str,
        region: str,
        expected_digest: Optional[str] = None,
    ) -> bytes:
        metadata = self._metadata.get(artifact_id)
        digest = expected_digest or (metadata.digest if metadata else None)
        deadline = self._clock() + self.replication_window_seconds
        attempts = 0
        last_digest = None

        while True:
            attempts += 1
            data = self._read_from_region(region, artifact_id)
            if data is not None and digest is None:
                return data
            if data is not None:
                last_digest = self._digest(data)
                if last_digest == digest:
                    return data

            if self._clock() >= deadline:
                break
            self._sleep(self.retry_interval_seconds)

        if digest and last_digest:
            raise ArtifactConsistencyError(
                artifact_id,
                region,
                digest,
                last_digest,
            )
        raise ArtifactMissingError(
            artifact_id,
            region,
            metadata.state if metadata else "missing",
            digest,
            attempts,
        )

    def _read_from_region(
        self,
        region: str,
        artifact_id: str,
    ) -> Optional[bytes]:
        bucket = self._buckets.get(region)
        if not bucket:
            return None
        return bucket.read(artifact_id)

    @staticmethod
    def _digest(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()


def sha256_digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
