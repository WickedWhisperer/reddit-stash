"""Static checks on the GitHub Actions setup (no network, no secrets)."""
import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
STORAGE_WRITERS = ["reddit_scraper.yml", "reddit-stash-mega-workflow.yml", "quarantine_duplicates.yml", "prune_archive.yml"]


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
