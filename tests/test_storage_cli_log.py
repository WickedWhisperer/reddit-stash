"""storage_utils --upload: the log is counted and always put back locally."""
import os

import pytest

import storage_utils
from utils.storage.base import StorageFileInfo, SyncResult


class FakeProvider:
    def __init__(self, result=None, log_error=None):
        self.result = result or SyncResult(uploaded=2, bytes_transferred=10)
        self.log_error = log_error
        self.log_uploads = []

    def get_provider_name(self):
        return "Dropbox"

    def upload_directory(self, local, remote, check_type="DIR"):
        # The log must already be out of the tree while directories are scanned.
        assert not os.path.exists(os.path.join(local, "file_log.json"))
        return self.result

    def upload_file(self, local_path, remote_path):
        if self.log_error:
            raise self.log_error
        self.log_uploads.append(remote_path)
        return StorageFileInfo(remote_path=remote_path, content_hash="h", size_bytes=7)


@pytest.fixture
def setup(monkeypatch, tmp_path):
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "file_log.json").write_text("{}")
    config = type("C", (), {"provider": type("P", (), {"value": "dropbox"})()})()
    seen = {}
    monkeypatch.setattr(storage_utils, "load_storage_config", lambda: config)
    monkeypatch.setattr(storage_utils, "_connect", lambda p: None)
    monkeypatch.setattr(storage_utils, "_load_local_dir", lambda **kw: str(archive))
    monkeypatch.setattr(storage_utils, "_load_check_type", lambda: "LOG")
    monkeypatch.setattr(storage_utils, "_remote_root_for", lambda name: "/reddit")
    monkeypatch.setattr(storage_utils, "_summary", lambda r: seen.setdefault("result", r) and "ok")

    def use(provider):
        monkeypatch.setattr(storage_utils, "get_storage_provider", lambda c: provider)

    return archive, tmp_path, use, seen


def _strays(tmp_path):
    return [p for p in tmp_path.iterdir() if "pending" in p.name]


def test_success_counts_the_log_and_restores_it_locally(setup):
    archive, tmp_path, use, seen = setup
    provider = FakeProvider()
    use(provider)
    assert storage_utils.cmd_upload(None) == 0
    assert provider.log_uploads == ["/reddit/file_log.json"]
    assert seen["result"].uploaded == 3  # 2 files + the log
    assert seen["result"].bytes_transferred == 17
    assert (archive / "file_log.json").read_text() == "{}"
    assert _strays(tmp_path) == []


def test_log_upload_failure_returns_1_and_restores_log(setup):
    archive, tmp_path, use, _ = setup
    use(FakeProvider(log_error=RuntimeError("boom")))
    assert storage_utils.cmd_upload(None) == 1
    assert (archive / "file_log.json").exists()
    assert _strays(tmp_path) == []


def test_file_errors_skip_the_log_upload_and_return_1(setup):
    archive, tmp_path, use, _ = setup
    provider = FakeProvider(result=SyncResult(failed=1, errors=["x: failed"]))
    use(provider)
    assert storage_utils.cmd_upload(None) == 1
    assert provider.log_uploads == []  # remote log is only replaced after a clean upload
    assert (archive / "file_log.json").exists()
    assert _strays(tmp_path) == []


def test_download_check_type_override_is_passed_to_provider(monkeypatch, tmp_path):
    import argparse
    import storage_utils as su

    seen = {}

    class P:
        def get_provider_name(self): return "fake"
        def connect(self): pass
        def download_directory(self, remote, local, check_type="DIR"):
            seen["check_type"] = check_type
            from utils.storage.base import SyncResult
            return SyncResult()

    cfg = type("C", (), {"provider": type("E", (), {"value": "dropbox"})(), "storage_root": "/r"})()
    monkeypatch.setattr(su, "load_storage_config", lambda: cfg)
    monkeypatch.setattr(su, "get_storage_provider", lambda c: P())
    monkeypatch.setattr(su, "_connect", lambda p: None)
    monkeypatch.setattr(su, "_load_local_dir", lambda **k: str(tmp_path))
    monkeypatch.setattr(su, "_load_check_type", lambda: "LOG")
    su.cmd_download(argparse.Namespace(check_type="MARKDOWN"))
    assert seen["check_type"] == "MARKDOWN"
    su.cmd_download(argparse.Namespace(check_type=None))
    assert seen["check_type"] == "LOG"


def test_only_from_uploads_just_the_listed_files(monkeypatch, tmp_path):
    import argparse
    import os
    import storage_utils as su

    archive = tmp_path / "archive"
    (archive / "a").mkdir(parents=True)
    (archive / "a" / "POST_1.md").write_text("changed")
    (archive / "a" / "POST_2.md").write_text("untouched")
    (archive / "file_log.json").write_text("{}")
    listing = tmp_path / "changed.txt"
    listing.write_text("a/POST_1.md\n")

    seen = {}

    class P:
        def get_provider_name(self): return "Fake"
        def upload_directory(self, local, remote, check_type="DIR"):
            seen["files"] = sorted(os.path.relpath(os.path.join(r, f), local)
                                   for r, _, fs in os.walk(local) for f in fs)
            from utils.storage.base import SyncResult
            return SyncResult(uploaded=len(seen["files"]))

    cfg = type("C", (), {"provider": type("E", (), {"value": "dropbox"})()})()
    monkeypatch.setattr(su, "load_storage_config", lambda: cfg)
    monkeypatch.setattr(su, "get_storage_provider", lambda c: P())
    monkeypatch.setattr(su, "_connect", lambda p: None)
    monkeypatch.setattr(su, "_load_local_dir", lambda **k: str(archive))
    monkeypatch.setattr(su, "_load_check_type", lambda: "LOG")
    monkeypatch.setattr(su, "_remote_root_for", lambda name: "/reddit")
    assert su.cmd_upload(argparse.Namespace(only_from=str(listing))) == 0
    assert seen["files"] == [os.path.join("a", "POST_1.md")]
    assert (archive / "file_log.json").exists() and (archive / "a" / "POST_2.md").exists()


def test_only_from_rejects_paths_outside_the_archive(monkeypatch, tmp_path):
    import argparse
    import storage_utils as su

    archive = tmp_path / "archive"
    archive.mkdir()
    listing = tmp_path / "changed.txt"
    listing.write_text("../secret.txt\n")
    (tmp_path / "secret.txt").write_text("x")
    monkeypatch.setattr(su, "_load_local_dir", lambda **k: str(archive))
    assert su.cmd_upload(argparse.Namespace(only_from=str(listing))) == 1
