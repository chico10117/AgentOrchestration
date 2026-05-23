from pathlib import Path

import yaml


WORKFLOW = (
    Path(__file__).resolve().parents[1]
    / ".github"
    / "workflows"
    / "ci.yml"
)
EXPECTED_IMAGES = {
    "scheduler": "scheduler",
    "executor": "executor",
    "sidecar": "sidecar",
}


def _scan_job():
    workflow = yaml.safe_load(WORKFLOW.read_text())
    return workflow["jobs"]["container-image-scan"]


def test_container_scan_uses_worker_image_matrix():
    matrix = _scan_job()["strategy"]["matrix"]["include"]
    image_targets = {entry["image"]: entry["target"] for entry in matrix}

    assert image_targets == EXPECTED_IMAGES


def test_each_worker_matrix_entry_is_built_scanned_and_recorded():
    steps = _scan_job()["steps"]
    step_names = [step["name"] for step in steps if "name" in step]

    assert "Validate image matrix entry" in step_names
    assert "Build ${{ matrix.image }} image" in step_names
    assert "Scan ${{ matrix.image }} image" in step_names
    assert "Record ${{ matrix.image }} scan digest" in step_names

    build_step = next(step for step in steps if step.get("id") == "build")
    scan_step = next(
        step
        for step in steps
        if step.get("name") == "Scan ${{ matrix.image }} image"
    )
    record_step = next(
        step
        for step in steps
        if step.get("name") == "Record ${{ matrix.image }} scan digest"
    )

    assert "--target \"${{ matrix.target }}\"" in build_step["run"]
    assert "--iidfile image-digest.txt" in build_step["run"]
    image_ref = scan_step["with"]["image-ref"]

    assert image_ref == "${{ steps.build.outputs.image_ref }}"
    assert "steps.build.outputs.image_digest" in record_step["run"]


def test_ci_fails_for_unsupported_worker_image_names():
    validate_step = next(
        step
        for step in _scan_job()["steps"]
        if step.get("name") == "Validate image matrix entry"
    )

    assert "Unsupported worker image matrix entry" in validate_step["run"]
    assert (
        "scheduler:scheduler|executor:executor|sidecar:sidecar"
        in validate_step["run"]
    )
    assert "exit 1" in validate_step["run"]
