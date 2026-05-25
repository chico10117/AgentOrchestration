import pytest

from src.common.data_lake import DataLakeIngestionPipeline, DataLakePolicyError


class TestDataLakeIngestionPipeline:
    def setup_method(self):
        self.pipeline = DataLakeIngestionPipeline(
            {
                "ops_warehouse": ["operational", "metrics"],
                "security_archive": ["security"],
            }
        )

    def test_ingest_requires_governance_manifest_fields(self):
        for field in ("purpose", "data_class", "owner", "destination"):
            manifest = {
                "purpose": "incident-review",
                "data_class": "operational",
                "owner": "orchestrator-team",
                "destination": "ops_warehouse",
            }
            manifest[field] = ""

            with pytest.raises(DataLakePolicyError, match=field):
                self.pipeline.ingest(manifest, [{"event": "task.completed"}])

    def test_ingest_rejects_destination_without_allowed_data_class(self):
        manifest = {
            "purpose": "threat-modeling",
            "data_class": "security",
            "owner": "security-team",
            "destination": "ops_warehouse",
        }

        with pytest.raises(DataLakePolicyError, match="does not allow"):
            self.pipeline.ingest(manifest, [{"event": "secret.scan"}])

    def test_ingest_rejects_unapproved_destination(self):
        manifest = {
            "purpose": "growth-dashboard",
            "data_class": "operational",
            "owner": "analytics-team",
            "destination": "ad_hoc_export",
        }

        with pytest.raises(DataLakePolicyError, match="not approved"):
            self.pipeline.ingest(manifest, [{"event": "task.started"}])

    def test_ingest_accepts_allowed_destination_and_records_audit(self):
        record = self.pipeline.ingest(
            {
                "purpose": "scheduler-health",
                "data_class": "operational",
                "owner": "orchestrator-team",
                "destination": "ops_warehouse",
            },
            [{"event": "task.started"}, {"event": "task.completed"}],
        )

        assert record["purpose"] == "scheduler-health"
        assert record["owner"] == "orchestrator-team"
        assert record["record_count"] == 2
        assert record["write_id"]

    def test_audit_report_lists_writes_by_purpose_and_owner(self):
        self.pipeline.ingest(
            {
                "purpose": "scheduler-health",
                "data_class": "operational",
                "owner": "orchestrator-team",
                "destination": "ops_warehouse",
            },
            [{"event": "task.started"}],
        )
        self.pipeline.ingest(
            {
                "purpose": "scheduler-health",
                "data_class": "metrics",
                "owner": "platform-observability",
                "destination": "ops_warehouse",
            },
            [{"metric": "queue.depth"}],
        )

        report = self.pipeline.audit_report()

        assert len(report["writes"]) == 2
        assert report["by_purpose"] == {"scheduler-health": 2}
        assert report["by_owner"] == {
            "orchestrator-team": 1,
            "platform-observability": 1,
        }
