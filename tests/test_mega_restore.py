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


def _listing(files, args=None):
    entries = [
        {"Path": rel, "Name": os.path.basename(rel), "Size": len(data), "IsDir": False}
        for rel, data in files.items()
    ]
    if args is not None and "--recursive" not in args:
        # Non-recursive listing: top-level files plus directories only.
        top = [e for e in entries if "/" not in e["Path"]]
        dirs = sorted({e["Path"].split("/")[0] for e in entries if "/" in e["Path"]})
        entries = top + [{"Path": d, "Name": d, "Size": -1, "IsDir": True} for d in dirs]
    return json.dumps(entries)


class FakeRclone:
    """Stands in for MegaStorageProvider._run / _run_streaming."""

    def __init__(self, files, fail_rels=(), corrupt_rels=(), exit_code=0, timeout_on_batch=None, with_log=True):
        self.files = dict(files)
        if with_log:
            self.files["file_log.json"] = b"{}"
        self.fail_rels = set(fail_rels)
        self.corrupt_rels = set(corrupt_rels)
        self.exit_code = exit_code
        self.timeout_on_batch = timeout_on_batch
        self.run_calls = []
        self.stream_calls = []

    def run(self, args, *, check=False, timeout=0):
        self.run_calls.append(args)
        if args[0] == "lsjson":
            return subprocess.CompletedProcess(args, 0, _listing(self.files, args), "")
        if args[0] == "copyto":
            src, dst = args[1], args[2]
            name = src.rsplit("/", 1)[-1]
            if name == "file_log.json" and "file_log.json" in self.files:
                with open(dst, "wb") as fh:
                    fh.write(self.files["file_log.json"])
                return subprocess.CompletedProcess(args, 0, "", "")
            return subprocess.CompletedProcess(args, 1, "", "object not found")  # manifest etc.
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
        assert result.downloaded == n + 1 and result.failed == 0  # files + file_log.json
        assert len(fake.stream_calls) == 1  # one restore process for all files
        counts[n] = len(fake.run_calls) + len(fake.stream_calls)
    assert counts[5] == counts[200]  # listing/manifest/log calls are fixed, not per file
    assert (tmp_path / "n5" / "sub1" / "POST_1.md").read_bytes() == b"content 1"


def test_download_splits_into_batches(monkeypatch, tmp_path):
    monkeypatch.setattr(MegaStorageProvider, "RESTORE_BATCH_SIZE", 10)
    fake = FakeRclone(_files(25))
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "DIR")
    assert result.downloaded == 26 and result.failed == 0  # 25 files + file_log.json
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
    (local_remote / "reddit" / "file_log.json").write_bytes(b"{}")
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
    (local_remote / "reddit" / "file_log.json").write_bytes(b"{}")
    provider = MegaStorageProvider(mega_remote="stashtest")
    provider._connected = True
    provider._remote_prefix = lambda d="": f"stashtest:{local_remote}/{(d or '').strip('/')}".rstrip("/")
    local_dir = tmp_path / "restored"
    (local_dir / "a").mkdir(parents=True)
    (local_dir / "a" / "POST_1.md").write_bytes(b"OLD-CONTENT")  # same size, different bytes

    result = provider.download_directory("reddit", str(local_dir), "DIR")
    assert result.failed == 0, result.errors
    assert (local_dir / "a" / "POST_1.md").read_bytes() == b"NEW-CONTENT"


# --- LOG mode and missing-log safety ---------------------------------------------


def test_log_mode_download_never_lists_or_restores_the_archive(monkeypatch, tmp_path):
    fake = FakeRclone(_files(500))
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 0 and result.downloaded == 1
    assert fake.stream_calls == []
    assert not any(c[0] == "lsjson" and "--recursive" in c for c in fake.run_calls)
    assert sorted(os.listdir(tmp_path)) == ["file_log.json"]


def test_empty_remote_without_log_is_a_fresh_start(monkeypatch, tmp_path):
    fake = FakeRclone({}, with_log=False)
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 0 and not result.errors


def test_archive_without_log_refuses_to_start_fresh(monkeypatch, tmp_path):
    fake = FakeRclone(_files(5), with_log=False)
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 1
    assert "no file_log.json" in result.errors[0]
    assert not (tmp_path / "file_log.json").exists()


def test_login_failure_is_not_mistaken_for_a_missing_log(monkeypatch, tmp_path):
    class LoginFails(FakeRclone):
        def run(self, args, *, check=False, timeout=0):
            self.run_calls.append(args)
            return subprocess.CompletedProcess(
                args, 1, "", "Failed to create file system: couldn't login: Object (typically, node or user) not found"
            )

    fake = LoginFails(_files(3))
    provider = _provider(monkeypatch, fake)
    with pytest.raises(RuntimeError):
        provider.download_directory("/reddit", str(tmp_path), "LOG")


@needs_rclone
def test_real_rclone_upload_in_log_mode_keeps_older_manifest_entries(local_remote, tmp_path):
    root = local_remote / "reddit"
    (root / "r_a").mkdir(parents=True)
    (root / "r_a" / "POST_old.md").write_bytes(b"old")
    (root / "file_log.json").write_bytes(b'{"old": 1}')
    (root / "media_manifest.json").write_text(json.dumps({
        "version": 1,
        "files": {
            "r_a/POST_old.md": {"hash": "h-old", "size": 3},
            "r_a/POST_gone.md": {"hash": "h-gone", "size": 9},  # no longer on remote
        },
    }))

    provider = MegaStorageProvider(mega_remote="stashtest")
    provider._connected = True
    provider._remote_prefix = lambda d="": f"stashtest:{local_remote}/{(d or '').strip('/')}".rstrip("/")
    local = tmp_path / "local"
    (local / "r_a").mkdir(parents=True)
    (local / "r_a" / "POST_new.md").write_bytes(b"brand new")
    (local / "file_log.json").write_bytes(b'{"old": 1, "new": 1}')

    result = provider.upload_directory(str(local), "reddit", "LOG")
    assert result.failed == 0, result.errors

    assert (root / "r_a" / "POST_old.md").read_bytes() == b"old"  # untouched
    assert (root / "r_a" / "POST_new.md").read_bytes() == b"brand new"
    assert json.loads((root / "file_log.json").read_text()) == {"old": 1, "new": 1}
    files = json.loads((root / "media_manifest.json").read_text())["files"]
    assert files["r_a/POST_old.md"] == {"hash": "h-old", "size": 3}  # kept from old manifest
    assert "r_a/POST_new.md" in files                                # added from local
    assert "r_a/POST_gone.md" not in files                           # dropped: not on remote


def test_exact_path_lookup_lists_only_the_parent_directory(monkeypatch):
    fake = FakeRclone(_files(300))
    provider = _provider(monkeypatch, fake)
    matches = provider._remote_matches("reddit", "file_log.json")
    assert len(matches) == 1
    lsjson_calls = [c for c in fake.run_calls if c[0] == "lsjson"]
    assert lsjson_calls and all("--recursive" not in c for c in lsjson_calls)


# --- remote configuration and error classification -------------------------------


def _config_provider(monkeypatch, listremotes_out, env):
    provider = MegaStorageProvider(mega_remote="mega")
    calls = []

    def fake_run(args, *, check=False, timeout=0):
        calls.append(args)
        if args[0] == "listremotes":
            return subprocess.CompletedProcess(args, 0, listremotes_out, "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(provider, "_run", fake_run)
    for key in ("MEGA_EMAIL", "MEGA_PASSWORD", "MEGA_2FA"):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return provider, calls


def test_config_create_obscures_password_and_keeps_flags_last(monkeypatch):
    provider, calls = _config_provider(
        monkeypatch, "", {"MEGA_EMAIL": "a@b.c", "MEGA_PASSWORD": "A" * 30, "MEGA_2FA": "123456"}
    )
    provider.connect()
    create = next(c for c in calls if c[0] == "config")
    assert "--obscure" in create and "--non-interactive" in create
    assert create.index("2fa") < create.index("--obscure")  # key/value pairs before flags


def test_remote_name_must_match_exactly(monkeypatch):
    provider, calls = _config_provider(
        monkeypatch, "oldmega:\nmega2:\n", {"MEGA_EMAIL": "a@b.c", "MEGA_PASSWORD": "pw"}
    )
    provider.connect()
    assert any(c[0] == "config" for c in calls)  # "oldmega:" must not count as "mega:"


def test_existing_remote_is_not_recreated(monkeypatch):
    provider, calls = _config_provider(monkeypatch, "other:\nmega:\n", {})
    provider.connect()
    assert not any(c[0] == "config" for c in calls)


@pytest.mark.parametrize("text,expected", [
    ("Failed to copyto: object not found", True),
    ("error reading source root directory: directory not found", True),
    ("Failed to create file system for \"mega:\": couldn't login: Object (typically, node or user) not found", False),
    ("couldn't login: wrong password", False),
    ("connection reset by peer", False),
    ("", False),
])
def test_is_missing_error(text, expected):
    assert mega_provider.is_missing_error(text) is expected


def test_manifest_login_failure_raises_instead_of_empty(monkeypatch):
    provider = MegaStorageProvider()
    provider._connected = True

    def fake_run(args, *, check=False, timeout=0):
        return subprocess.CompletedProcess(
            args, 1, "", "couldn't login: Object (typically, node or user) not found"
        )

    monkeypatch.setattr(provider, "_run", fake_run)
    with pytest.raises(RuntimeError):
        provider._load_remote_manifest("/reddit")


def test_markdown_mode_restores_only_markdown(monkeypatch, tmp_path):
    files = {"a/POST_1.md": b"md", "a/1.jpg": b"jpg", "a/2.mp4": b"mp4", "b/POST_2.md": b"md2"}
    fake = FakeRclone(files)
    provider = _provider(monkeypatch, fake)
    result = provider.download_directory("/reddit", str(tmp_path), "MARKDOWN")
    assert result.failed == 0 and result.downloaded == 3  # two Markdown files plus the log
    assert (tmp_path / "a" / "POST_1.md").exists() and (tmp_path / "b" / "POST_2.md").exists()
    assert not (tmp_path / "a" / "1.jpg").exists() and not (tmp_path / "a" / "2.mp4").exists()


# --- direct, verified upload (no staging folders) -----------------------------------


def _local_provider(local_remote):
    provider = MegaStorageProvider(mega_remote="stashtest")
    provider._connected = True
    provider._remote_prefix = lambda d="": f"stashtest:{local_remote}/{(d or '').strip('/')}".rstrip("/")
    return provider


@needs_rclone
def test_real_rclone_direct_upload_replaces_adds_and_creates_no_staging(local_remote, tmp_path):
    root = local_remote / "reddit"
    (root / "a").mkdir(parents=True)
    (root / "a" / "POST_1.md").write_bytes(b"old content")
    (root / "a" / "keep.md").write_bytes(b"same")
    (root / "file_log.json").write_bytes(b"{}")
    provider = _local_provider(local_remote)

    local = tmp_path / "local"
    (local / "a").mkdir(parents=True)
    (local / "b" / "deep").mkdir(parents=True)
    (local / "a" / "POST_1.md").write_bytes(b"NEW content, longer")   # replaces
    (local / "a" / "same_size.md").write_bytes(b"12345")             # new
    (local / "b" / "deep" / "pic one.jpg").write_bytes(b"\xff\xd8")  # new, special name
    (local / "a" / "keep.md").write_bytes(b"same")

    result = provider.upload_directory(str(local), "reddit", "DIR")
    assert result.failed == 0, result.errors
    assert (root / "a" / "POST_1.md").read_bytes() == b"NEW content, longer"
    assert (root / "b" / "deep" / "pic one.jpg").read_bytes() == b"\xff\xd8"
    assert result.uploaded >= 4  # 3 changed files + manifest

    # nothing but archive content: no staging folder of any kind was created
    assert not (root / ".reddit-stash-staging").exists()
    assert not (local_remote / "reddit.staging").exists()
    assert sorted(p.name for p in local_remote.iterdir()) == ["reddit"]


@needs_rclone
def test_real_rclone_same_size_change_is_uploaded(local_remote, tmp_path):
    root = local_remote / "reddit"
    (root / "a").mkdir(parents=True)
    (root / "a" / "POST_1.md").write_bytes(b"OLD-CONTENT")
    (root / "file_log.json").write_bytes(b"{}")
    local = tmp_path / "local"
    (local / "a").mkdir(parents=True)
    (local / "a" / "POST_1.md").write_bytes(b"NEW-CONTENT")
    result = _local_provider(local_remote).upload_directory(str(local), "reddit", "DIR")
    assert result.failed == 0, result.errors
    assert (root / "a" / "POST_1.md").read_bytes() == b"NEW-CONTENT"


class _UploadFake(MegaStorageProvider):
    """Records rclone calls; models a remote that gets files only if `deliver` is true."""

    def __init__(self, files_on_remote, deliver=True, exit_code=0):
        super().__init__(mega_remote="stashtest")
        self._connected = True
        self.calls = []
        self.remote = dict(files_on_remote)   # rel -> [sizes]
        self.deliver, self.exit_code = deliver, exit_code
        self.copied = False

    def _run(self, args, **kw):
        self.calls.append(args[0])
        if args[0] == "copyto" and args[1].startswith("stashtest:"):
            return subprocess.CompletedProcess(args, 1, "", "object not found")  # no remote manifest
        if args[0] == "copyto":  # manifest / log upload
            self.remote.setdefault(os.path.basename(args[2]), [os.path.getsize(args[1])])
        return subprocess.CompletedProcess(args, 0, "[]" if args[0] == "lsjson" else "", "")

    def _run_streaming(self, args, *, timeout):
        self.calls.append(args[0])
        if args[0] == "copy" and self.deliver:
            local_root = args[1]
            with open(args[args.index("--files-from-raw") + 1], encoding="utf-8") as fh:
                for rel in (line.strip() for line in fh if line.strip()):
                    self.remote[rel] = [os.path.getsize(os.path.join(local_root, rel))]
        return self.exit_code

    def list_files(self, d, recursive=True):
        return [mega_provider.StorageFileInfo(remote_path=f"{d}/{rel}", size_bytes=size)
                for rel, sizes in self.remote.items() for size in sizes]


def _tree(tmp_path, n):
    local = tmp_path / f"l{n}"
    (local / "sub").mkdir(parents=True)
    for i in range(n):
        (local / "sub" / f"POST_{i}.md").write_bytes(b"x" * 5)
    return local


def test_upload_uses_a_fixed_number_of_rclone_processes(tmp_path):
    counts = {}
    for n in (3, 120):
        prov = _UploadFake({})
        result = prov.upload_directory(str(_tree(tmp_path, n)), "reddit", "DIR")
        assert result.failed == 0, result.errors
        assert result.uploaded == n + 1  # files + manifest
        counts[n] = len(prov.calls)
    assert counts[3] == counts[120]


def test_files_that_never_arrived_are_a_failure_and_commit_nothing(tmp_path):
    prov = _UploadFake({}, deliver=False)
    local = _tree(tmp_path, 3)
    (local / "file_log.json").write_text("{}")
    result = prov.upload_directory(str(local), "reddit", "DIR")
    assert result.failed == 3 and result.uploaded == 0
    assert any("missing after upload" in e for e in result.errors)
    assert "media_manifest.json" not in prov.remote and "file_log.json" not in prov.remote


def test_nonzero_exit_is_reported_even_if_files_arrived(tmp_path):
    prov = _UploadFake({}, exit_code=1)
    result = prov.upload_directory(str(_tree(tmp_path, 2)), "reddit", "DIR")
    assert any("rclone exited with code 1" in e for e in result.errors)
    assert "media_manifest.json" not in prov.remote  # no manifest/log after an error


def test_wrong_size_after_upload_is_a_failure(tmp_path):
    class Short(_UploadFake):
        def _run_streaming(self, args, *, timeout):
            code = super()._run_streaming(args, timeout=timeout)
            self.remote["sub/POST_0.md"] = [2]  # truncated on the remote
            return code

    prov = Short({})
    result = prov.upload_directory(str(_tree(tmp_path, 2)), "reddit", "DIR")
    assert result.failed == 1 and any("POST_0.md" in e for e in result.errors)


def test_duplicate_remote_copies_are_reported_not_guessed(tmp_path):
    prov = _UploadFake({"sub/POST_0.md": [3, 3]})
    local = _tree(tmp_path, 2)
    result = prov.upload_directory(str(local), "reddit", "DIR")
    assert any("exists 2 times" in e and "POST_0.md" in e for e in result.errors)
    assert prov.remote["sub/POST_1.md"] == [5]  # the other file still went up
    assert "deletefile" not in prov.calls and "delete" not in prov.calls


def test_legacy_staging_leftovers_are_reported_and_kept(tmp_path, capsys):
    class WithLeftovers(_UploadFake):
        def list_files(self, d, recursive=True):
            if d.endswith(".reddit-stash-staging"):
                return [mega_provider.StorageFileInfo(remote_path=f"{d}/tok/a.md", size_bytes=1)]
            return super().list_files(d, recursive)

    prov = WithLeftovers({})
    prov.upload_directory(str(_tree(tmp_path, 1)), "reddit", "DIR")
    assert "left in the old MEGA staging folder" in capsys.readouterr().out
    assert "deletefile" not in prov.calls and "purge" not in prov.calls


def test_rclone_runs_with_hard_delete_unless_disabled(monkeypatch):
    monkeypatch.delenv("RCLONE_MEGA_HARD_DELETE", raising=False)
    monkeypatch.delenv("MEGA_KEEP_TRASH", raising=False)
    assert MegaStorageProvider._rclone_env()["RCLONE_MEGA_HARD_DELETE"] == "true"
    monkeypatch.setenv("MEGA_KEEP_TRASH", "1")
    assert "RCLONE_MEGA_HARD_DELETE" not in MegaStorageProvider._rclone_env()
