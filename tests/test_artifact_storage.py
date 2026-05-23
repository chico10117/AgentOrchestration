import pytest

from src.storage.artifacts import (
    ArtifactConsistencyError,
    ArtifactMetadata,
    ArtifactMissingError,
    InMemoryArtifactBucket,
    ReplicatedArtifactReader,
    sha256_digest,
)


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []
        self.after_sleep = None

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds
        if self.after_sleep:
            self.after_sleep()


def test_cross_region_read_retries_until_replica_arrives():
    artifact_id = "artifact-1"
    data = b"finished artifact"
    replica = InMemoryArtifactBucket()
    primary = InMemoryArtifactBucket({artifact_id: data})
    clock = FakeClock()
    metadata = {
        artifact_id: ArtifactMetadata(
            artifact_id=artifact_id,
            digest=sha256_digest(data),
            primary_region="iad1",
            replicated_regions=("fra1",),
            state="replicating",
        )
    }

    def replicate_after_first_sleep():
        replica.write(artifact_id, data)
        clock.after_sleep = None

    clock.after_sleep = replicate_after_first_sleep
    reader = ReplicatedArtifactReader(
        {"fra1": replica, "iad1": primary},
        metadata,
        replication_window_seconds=3,
        retry_interval_seconds=1,
        clock=clock,
        sleep=clock.sleep,
    )

    assert reader.read(artifact_id, "fra1") == data
    assert clock.sleeps == [1]


def test_digest_mismatch_retries_before_consistency_error():
    artifact_id = "artifact-2"
    stale = b"stale artifact"
    expected = b"fresh artifact"
    replica = InMemoryArtifactBucket({artifact_id: stale})
    clock = FakeClock()
    metadata = {
        artifact_id: ArtifactMetadata(
            artifact_id=artifact_id,
            digest=sha256_digest(expected),
            primary_region="iad1",
            replicated_regions=("fra1",),
            state="replicating",
        )
    }
    reader = ReplicatedArtifactReader(
        {"fra1": replica},
        metadata,
        replication_window_seconds=1,
        retry_interval_seconds=1,
        clock=clock,
        sleep=clock.sleep,
    )

    with pytest.raises(ArtifactConsistencyError) as exc:
        reader.read(artifact_id, "fra1")

    assert exc.value.region_checked == "fra1"
    assert exc.value.expected_digest == sha256_digest(expected)
    assert exc.value.actual_digest == sha256_digest(stale)
    assert clock.sleeps == [1]


def test_missing_error_includes_metadata_state_and_region():
    artifact_id = "artifact-3"
    metadata = {
        artifact_id: ArtifactMetadata(
            artifact_id=artifact_id,
            digest=sha256_digest(b"eventual artifact"),
            primary_region="iad1",
            replicated_regions=("fra1",),
            state="replicating",
        )
    }
    reader = ReplicatedArtifactReader(
        {"fra1": InMemoryArtifactBucket()},
        metadata,
        replication_window_seconds=0,
        retry_interval_seconds=0,
    )

    with pytest.raises(ArtifactMissingError) as exc:
        reader.read(artifact_id, "fra1")

    assert exc.value.metadata_state == "replicating"
    assert exc.value.region_checked == "fra1"
    assert exc.value.digest == metadata[artifact_id].digest
