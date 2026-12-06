"""Tests for the MEGA restore path: bounded rclone calls, batching, and failure reporting.

Most tests mock rclone. The integration tests run the real rclone binary against a
local folder (rclone's `local` backend, defined through environment variables), so
they check the copy flags without needing a MEGA account. They are skipped when
rclone is not installed.
"""
import json
import os
import shutil
import subprocess
import subprocess as sp

import pytest

from utils.storage import mega_provider
from utils.storage.mega_provider import MegaStorageProvider, RcloneTimeout


def _listing(files):
    return json.dumps([
        {"Path": rel, "Name": os.path.basename(rel), "Size": len(data), "IsDir": False}
        for rel, data in files.items()
    ])


class FakeRclone:
    """Stands in for MegaStorageProvider._run / _run_streaming."""

    def __init__(self, files, fail_rels=(), corrupt_rels=(), exit_code=0, timeout_on_batch=None):
        self.files = files
        self.fail_rels = set(fail_rels)
        self.corrupt_rels = set(corrupt_rels)
        self.exit_code = exit_code
        self.timeout_on_batch = timeout_on_batch
        self.run_calls = []
        self.stream_calls = []

    def run(self, args, *, check=False, timeout=0):
        self.run_calls.append(args)
        if args[0] == "lsjson":
            return subprocess.CompletedProcess(args, 0, _listing(self.files), "")
        if args[0] == "copyto":  # manifest download: not present
            return subprocess.CompletedProcess(args, 1, "", "object not found")
        raise AssertionError(f"unexpected rclone call: {args}")

    def stream(self, args, *, timeout):
        self.stream_calls.append(args)
        if self.timeout_on_batch == len(self.stream_calls):
            raise RcloneTimeout("rclone copy timed out after 3600s")
        local_root = args[2]
        list_path = args[args.index("--files-from-raw") + 1]
        with open(list_path, encoding="utf-8") as fh:
            rels = [line.rstrip("\n") for line in fh if line.strip()]
        for rel in rels:
            if rel in self.fail_rels:
                continue
            dest = os.path.join(local_root, rel)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            data = self.files[rel]
            if rel in self.corrupt_rels:
                data = data[:-1]
            with open(dest, "wb") as fh:
                fh.write(data)
        return self.exit_code


def _provider(monkeypatch, fake):
    provider = MegaStorageProvider()
    provider._connected = True
    monkeypatch.setattr(provider, "_run", fake.run)
    monkeypatch.setattr(provider, "_run_streaming", fake.stream)
    return provider


def _files(n, prefix="sub"):
    return {f"{prefix}{i % 3}/POST_{i}.md": f"content {i}".encode() for i in range(n)}


def test_rclone_process_count_does_not_grow_with_file_count(monkeypatch, tmp_path):
    counts = {}
    for n in (5, 200):
        fake = FakeRclone(_files(n))
        provider = _provider(monkeypatch, fake)
        local = tmp_path / f"n{n}"
        result = provider.download_directory("/reddit", str(local), "DIR")
        assert result.downloaded == n and result.failed == 0
        assert len(fake.stream_calls) == 1  # one restore process for all files
        counts[n] = len(fake.run_calls) + len(fake.stream_calls)
    assert counts[5] == counts[200]  # listing/manifest/log calls are fixed, not per file
    assert (tmp_path / "n5" / "sub1" / "POST_1.md").read_bytes() == b"content 1"


def test_download_splits_into_batches(monkeypatch, tmp_path):
    monkeypatch.setattr(MegaStorageProvider, "RESTORE_BATCH_SIZE", 10)
    fake = FakeRclone(_files(25))
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert result.downloaded == 25 and result.failed == 0
    assert len(fake.stream_calls) == 3


def test_missing_file_after_rclone_exit_zero_is_a_failure(monkeypatch, tmp_path):
    files = _files(5)
    missing = sorted(files)[0]
    fake = FakeRclone(files, fail_rels=[missing])
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert result.failed == 1 and result.downloaded == 4
    assert any(missing in e for e in result.errors)


def test_size_mismatch_is_a_failure(monkeypatch, tmp_path):
    files = _files(3)
    bad = sorted(files)[1]
    fake = FakeRclone(files, corrupt_rels=[bad])
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert result.failed == 1
    assert any("size" in e and bad in e for e in result.errors)


def test_nonzero_exit_code_is_reported_even_if_files_arrived(monkeypatch, tmp_path):
    fake = FakeRclone(_files(4), exit_code=1)
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert any("exited with code 1" in e for e in result.errors)
    assert result.errors  # the CLI turns any error into a non-zero exit status


def test_timeout_aborts_remaining_batches_and_is_reported(monkeypatch, tmp_path):
    monkeypatch.setattr(MegaStorageProvider, "RESTORE_BATCH_SIZE", 10)
    fake = FakeRclone(_files(25), timeout_on_batch=2)
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert len(fake.stream_calls) == 2  # batch 3 never started
    assert result.downloaded == 10
    assert result.failed == 15
    assert any("timed out" in e for e in result.errors)
    assert any("not attempted" in e for e in result.errors)


def test_duplicate_remote_paths_still_refuse_restore(monkeypatch, tmp_path):
    class Dup(FakeRclone):
        def run(self, args, *, check=False, timeout=0):
            if args[0] == "lsjson":
                entry = {"Path": "a/POST_1.md", "Name": "POST_1.md", "Size": 3, "IsDir": False}
                return subprocess.CompletedProcess(args, 0, json.dumps([entry, entry]), "")
            return super().run(args, check=check, timeout=timeout)

    fake = Dup({"a/POST_1.md": b"abc"})
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert result.failed >= 1
    assert any("refusing ambiguous restore" in e for e in result.errors)
    assert not (tmp_path / "a" / "POST_1.md").exists()


def test_connect_configures_remote_only_once(monkeypatch):
    provider = MegaStorageProvider()
    calls = []
    monkeypatch.setattr(provider, "_ensure_remote_configured", lambda: calls.append(1))
    provider.connect()
    provider.connect()
    provider.connect()
    assert len(calls) == 1


def test_run_raises_rclone_timeout(monkeypatch):
    provider = MegaStorageProvider()
    monkeypatch.setattr(mega_provider.shutil, "which", lambda name: "/usr/bin/rclone")

    def boom(*a, **k):
        raise sp.TimeoutExpired(cmd="rclone", timeout=k.get("timeout"))

    monkeypatch.setattr(mega_provider.subprocess, "run", boom)
    with pytest.raises(RcloneTimeout):
        provider._run(["lsjson", "mega:"], timeout=1)
    with pytest.raises(RcloneTimeout):
        provider._run_streaming(["copy", "a", "b"], timeout=1)


def test_listing_timeout_is_an_error_not_an_empty_remote(monkeypatch):
    provider = MegaStorageProvider()
    monkeypatch.setattr(mega_provider.shutil, "which", lambda name: "/usr/bin/rclone")

    def boom(*a, **k):
        raise sp.TimeoutExpired(cmd="rclone", timeout=1)

    monkeypatch.setattr(mega_provider.subprocess, "run", boom)
    with pytest.raises(RuntimeError):
        provider.list_files("/reddit")


# --- integration against rclone's local backend --------------------------------

needs_rclone = pytest.mark.skipif(shutil.which("rclone") is None, reason="rclone not installed")


@pytest.fixture
def local_remote(monkeypatch, tmp_path):
    """A rclone remote named 'stashtest' backed by a local folder."""
    monkeypatch.setenv("RCLONE_CONFIG_STASHTEST_TYPE", "local")
    monkeypatch.setenv("RCLONE_CONFIG", str(tmp_path / "empty-rclone.conf"))
    remote_root = tmp_path / "remote"
    remote_root.mkdir()
    return remote_root


@needs_rclone
def test_real_rclone_restores_nested_files_with_special_names(local_remote, tmp_path):
    names = {
        "AskReddit/POST_abc.md": b"hello",
        "AskReddit/media/pic one.jpg": b"\xff\xd8\xff",
        "r_x/#hash_name.md": b"starts with hash",
        "r_x/ lead space.md": b"leading space",
        "r_x/deep/er/COMMENT_1.md": b"deep",
    }
    for rel, data in names.items():
        dest = local_remote / "reddit" / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    (local_remote / "reddit" / ".reddit-stash-staging").mkdir()
    (local_remote / "reddit" / ".reddit-stash-staging" / "leftover.md").write_bytes(b"x")

    provider = MegaStorageProvider(mega_remote="stashtest")
    provider._connected = True
    # Point the remote at the local folder: "stashtest:<abs path>".
    provider._remote_prefix = lambda d="": f"stashtest:{local_remote}/{(d or '').strip('/')}".rstrip("/")
    local_dir = tmp_path / "restored"
    result = provider.download_directory("reddit", str(local_dir), "DIR")

    assert result.failed == 0, result.errors
    for rel, data in names.items():
        assert (local_dir / rel).read_bytes() == data
    assert not (local_dir / ".reddit-stash-staging").exists()


@needs_rclone
def test_real_rclone_overwrites_same_size_stale_local_file(local_remote, tmp_path):
    remote_file = local_remote / "reddit" / "a" / "POST_1.md"
    remote_file.parent.mkdir(parents=True)
    remote_file.write_bytes(b"NEW-CONTENT")
    provider = MegaStorageProvider(mega_remote="stashtest")
    provider._connected = True
    provider._remote_prefix = lambda d="": f"stashtest:{local_remote}/{(d or '').strip('/')}".rstrip("/")
    local_dir = tmp_path / "restored"
    (local_dir / "a").mkdir(parents=True)
    (local_dir / "a" / "POST_1.md").write_bytes(b"OLD-CONTENT")  # same size, different bytes

    result = provider.download_directory("reddit", str(local_dir), "DIR")
    assert result.failed == 0, result.errors
    assert (local_dir / "a" / "POST_1.md").read_bytes() == b"NEW-CONTENT"
