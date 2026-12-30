"""Static checks on the GitHub Actions setup (no network, no secrets)."""
import os
import re
import subprocess
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
STORAGE_WRITERS = ["reddit_scraper.yml", "reddit-stash-mega-workflow.yml", "quarantine_duplicates.yml", "repair_media.yml"]


def _load(name):
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def test_every_workflow_that_writes_to_storage_shares_one_concurrency_group():
    groups = {name: (_load(name).get("concurrency") or {}).get("group") for name in STORAGE_WRITERS}
    assert all(groups.values()), groups
    assert len(set(groups.values())) == 1, f"separate groups allow simultaneous writes: {groups}"
    for name in STORAGE_WRITERS:
        assert _load(name)["concurrency"].get("cancel-in-progress") is False, name


def test_rclone_is_never_installed_from_the_distribution_package():
    offenders = []
    for path in [*WORKFLOWS.glob("*.yml"), ROOT / "Dockerfile"]:
        text = path.read_text(encoding="utf-8")
        if re.search(r"(apt-get|apt)\s+install[^\n]*\brclone\b", text):
            offenders.append(path.name)
    assert offenders == [], f"distro rclone has no mega backend: {offenders}"


def test_every_script_referenced_by_workflows_and_dockerfile_exists():
    missing = []
    for path in [*WORKFLOWS.glob("*.yml"), ROOT / "Dockerfile"]:
        for ref in re.findall(r"scripts/[\w./-]+\.sh", path.read_text(encoding="utf-8")):
            if not (ROOT / ref).is_file():
                missing.append(f"{path.name}: {ref}")
    assert missing == []


def test_workflow_inputs_are_not_pasted_into_shell_commands():
    text = (WORKFLOWS / "quarantine_duplicates.yml").read_text(encoding="utf-8")
    run_blocks = re.findall(r"run: \|\n((?:[ ]{10,}.*\n?)+)", text)
    assert run_blocks
    for block in run_blocks:
        assert "${{ inputs.remote_directory }}" not in block


def test_mega_settings_use_log_mode_and_do_not_share_the_dropbox_folder():
    import configparser

    mega = configparser.ConfigParser()
    mega.read(ROOT / "mega_settings.ini")
    dropbox = configparser.ConfigParser()
    dropbox.read(ROOT / "settings.ini")
    assert mega["Settings"]["check_type"].upper() == "LOG"
    assert dropbox["Settings"]["check_type"].upper() == "LOG"
    assert mega["Settings"]["save_directory"] != dropbox["Settings"]["save_directory"]


def test_prune_workflow_shares_the_storage_lock_and_takes_inputs_via_env():
    wf = _load("prune_archive.yml")
    assert wf["concurrency"]["group"] == "reddit-stash-storage"
    assert wf["concurrency"]["cancel-in-progress"] is False
    text = (WORKFLOWS / "prune_archive.yml").read_text(encoding="utf-8")
    run_blocks = re.findall(r"run: \|\n((?:\s{10}.*\n)+)", text)
    assert not any("${{ inputs." in block for block in run_blocks), "inputs must go through env vars"


@pytest.mark.parametrize(
    "secret, expected",
    [("dropbox", "dropbox"), ("mega", "dropbox"), (" MEGA ", "dropbox"), ("", "dropbox"), ("s3", "s3")],
)
def test_main_workflow_never_becomes_a_second_mega_run(secret, expected, tmp_path):
    steps = _load("reddit_scraper.yml")["jobs"]["run-script"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "storage")
    output = tmp_path / "output"
    subprocess.run(
        ["bash", "-eo", "pipefail", "-c", script],
        env={**os.environ, "STORAGE_PROVIDER": secret, "GITHUB_OUTPUT": str(output)},
        check=True,
    )
    assert output.read_text().strip() == f"provider={expected}"
