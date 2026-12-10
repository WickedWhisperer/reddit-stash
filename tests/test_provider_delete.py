import subprocess
from types import SimpleNamespace

import pytest

from utils.storage.mega_provider import MegaStorageProvider


def _mega(monkeypatch, returncode, stderr=""):
    p = MegaStorageProvider()
    p._connected = True
    calls = []

    def run(args, **kw):
        calls.append(args)
        return subprocess.CompletedProcess(args, returncode, "", stderr)

    monkeypatch.setattr(p, "_run", run)
    return p, calls


def test_mega_delete_file_targets_exact_path(monkeypatch):
    p, calls = _mega(monkeypatch, 0)
    assert p.delete_file("reddit_mega/pics/abc.mp4") is True
    assert calls == [["deletefile", "mega:reddit_mega/pics/abc.mp4"]]


def test_mega_delete_missing_file_is_not_an_error(monkeypatch):
    p, _ = _mega(monkeypatch, 1, "object not found")
    assert p.delete_file("reddit_mega/x.mp4") is False


def test_mega_delete_real_failure_raises(monkeypatch):
    p, _ = _mega(monkeypatch, 1, "permission denied")
    with pytest.raises(RuntimeError):
        p.delete_file("reddit_mega/x.mp4")


def test_dropbox_delete_file(monkeypatch):
    dp = pytest.importorskip("utils.storage.dropbox_provider")
    dp._ensure_dropbox()
    prov = dp.DropboxStorageProvider("/reddit")
    deleted = []
    prov._dbx = SimpleNamespace(files_delete_v2=lambda path: deleted.append(path))
    assert prov.delete_file("/reddit/a/1.jpg") is True and deleted == ["/reddit/a/1.jpg"]
