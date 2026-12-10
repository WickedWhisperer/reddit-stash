"""Dropbox restore must keep the original case of file and folder names.

Dropbox reports both `path_lower` (always lower-case) and `path_display` (cased).
Using path_lower for local file names turned POST_abc.md into post_abc.md, which the
archive index (case-sensitive POST_/COMMENT_ prefixes) no longer recognised, so
check_type=DIR reprocessed the whole archive on every run.
"""
import datetime
import hashlib

import pytest

dropbox_files = pytest.importorskip("dropbox.files")

from utils.file_operations import get_existing_files_from_dir
from utils.storage import dropbox_provider as dp


@pytest.fixture(autouse=True)
def _sdk_loaded():
    dp._ensure_dropbox()  # the provider imports the SDK lazily


def _meta(display_path, data):
    return dropbox_files.FileMetadata(
        name=display_path.rsplit("/", 1)[-1],
        id="id:" + display_path,
        client_modified=datetime.datetime(2026, 1, 1),
        server_modified=datetime.datetime(2026, 1, 1),
        rev="0123456789",
        size=len(data),
        path_lower=display_path.lower(),
        path_display=display_path,
        content_hash=hashlib.sha256(display_path.encode()).hexdigest(),
    )


class _Response:
    def __init__(self, content):
        self.content = content


class FakeDbx:
    def __init__(self, files, page_size=2):
        self.files = files  # {display_path: bytes}
        self.page_size = page_size
        self.downloads = []

    def _page(self, start):
        items = sorted(self.files.items())
        chunk = items[start:start + self.page_size]
        result = type("R", (), {})()
        result.entries = [_meta(p, d) for p, d in chunk]
        result.has_more = start + self.page_size < len(items)
        result.cursor = str(start + self.page_size)
        return result

    def files_list_folder(self, path, recursive=False):
        return self._page(0)

    def files_list_folder_continue(self, cursor):
        return self._page(int(cursor))

    def files_download(self, path):
        self.downloads.append(path)
        key = next(p for p in self.files if p.lower() == path.lower())
        return _meta(key, self.files[key]), _Response(self.files[key])


FILES = {
    "/reddit/AskReddit/POST_abc123.md": b"post",
    "/reddit/AskReddit/COMMENT_def456.md": b"comment",
    "/reddit/AskReddit/media/Pic_One.JPG": b"\xff\xd8",
    "/reddit/Python/SAVED_POST_ghi789.md": b"saved",
    "/reddit/file_log.json": b"{}",
}


def test_list_files_returns_display_case_and_follows_pagination():
    infos = dp.list_files_with_hashes(FakeDbx(FILES, page_size=2), "/reddit")
    assert sorted(i.remote_path for i in infos) == sorted(FILES)  # all pages, original case


def test_restore_keeps_case_of_folders_and_files(tmp_path):
    result = dp._download_directory_tree(FakeDbx(FILES), "/reddit", str(tmp_path))
    assert result.failed == 0 and result.downloaded == len(FILES)
    assert (tmp_path / "AskReddit" / "POST_abc123.md").read_bytes() == b"post"
    assert (tmp_path / "AskReddit" / "media" / "Pic_One.JPG").exists()
    assert not (tmp_path / "askreddit").exists()


def test_restored_archive_is_recognised_by_dir_mode_index(tmp_path):
    before = tmp_path / "original"
    for rel, data in FILES.items():
        if rel.endswith(".md"):
            dest = before / rel[len("/reddit/"):]
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
    expected = get_existing_files_from_dir(str(before))
    assert expected  # sanity: the fixture really produces index keys

    restored = tmp_path / "restored"
    dp._download_directory_tree(FakeDbx(FILES), "/reddit", str(restored))
    assert get_existing_files_from_dir(str(restored)) == expected


def test_download_requests_use_the_cased_remote_path(tmp_path):
    dbx = FakeDbx(FILES)
    dp._download_directory_tree(dbx, "/reddit", str(tmp_path))
    assert "/reddit/AskReddit/POST_abc123.md" in dbx.downloads
    assert not any(p == p.lower() and p != "/reddit/file_log.json" and "POST_" in p.upper() and p.islower() for p in dbx.downloads)


# --- LOG-mode download guard and per-file upload failures -------------------------

from dropbox.exceptions import ApiError  # noqa: E402
from utils.storage.base import StorageFileInfo  # noqa: E402


def _not_found_download():
    return ApiError("rid", dropbox_files.DownloadError.path(dropbox_files.LookupError.not_found), "", "en")


def _not_found_list():
    return ApiError("rid", dropbox_files.ListFolderError.path(dropbox_files.LookupError.not_found), "", "en")


class LogDbx(FakeDbx):
    """files_download of file_log.json fails with not_found unless the log exists."""

    def __init__(self, files, folder_exists=True):
        super().__init__(files)
        self.folder_exists = folder_exists

    def files_download(self, path):
        if path.lower() not in {p.lower() for p in self.files}:
            raise _not_found_download()
        return super().files_download(path)

    def files_list_folder(self, path, recursive=False):
        if not self.folder_exists:
            raise _not_found_list()
        return super().files_list_folder(path, recursive)


def _provider(dbx, monkeypatch):
    monkeypatch.setattr(dp.time, "sleep", lambda *_: None)
    provider = dp.DropboxStorageProvider("/reddit")
    provider._dbx = dbx
    return provider


def test_log_mode_downloads_only_the_log(tmp_path, monkeypatch):
    dbx = LogDbx(FILES)
    result = _provider(dbx, monkeypatch).download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 0 and result.downloaded == 1
    assert dbx.downloads == ["/reddit/file_log.json"]
    assert [p.name for p in tmp_path.iterdir()] == ["file_log.json"]


def test_log_mode_empty_folder_is_a_fresh_start(tmp_path, monkeypatch):
    dbx = LogDbx({}, folder_exists=False)
    result = _provider(dbx, monkeypatch).download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 0 and not result.errors


def test_log_mode_archive_without_log_refuses_to_start_fresh(tmp_path, monkeypatch):
    files = {k: v for k, v in FILES.items() if not k.endswith("file_log.json")}
    result = _provider(LogDbx(files), monkeypatch).download_directory("/reddit", str(tmp_path), "LOG")
    assert result.failed == 1
    assert "no file_log.json" in result.errors[0]
    assert not (tmp_path / "file_log.json").exists()


def test_one_unreadable_file_is_reported_not_fatal(tmp_path, monkeypatch):
    for name in ("good.md", "bad.md"):
        (tmp_path / name).write_text(name)
    provider = _provider(object(), monkeypatch)
    uploaded = []
    monkeypatch.setattr(provider, "list_files", lambda _d: [
        StorageFileInfo(remote_path="/reddit/bad.md", content_hash="x" * 64, size_bytes=1),
    ])
    monkeypatch.setattr(provider, "_raw_upload", lambda path, remote: uploaded.append(remote) or 4)

    def hashing(path):
        if path.endswith("bad.md"):
            raise OSError("permission denied")
        return "y" * 64

    monkeypatch.setattr(dp, "_dropbox_content_hash", hashing)
    result = provider.upload_directory(str(tmp_path), "/reddit", "LOG")
    assert result.uploaded == 1 and uploaded == ["/reddit/good.md"]
    assert result.failed == 1 and "bad.md" in result.errors[0]


def test_markdown_mode_skips_media_files(monkeypatch, tmp_path):
    from types import SimpleNamespace
    infos = [
        SimpleNamespace(remote_path="/reddit/a/POST_1.md", content_hash="x" * 64),
        SimpleNamespace(remote_path="/reddit/a/POST_1/pic.jpg", content_hash="y" * 64),
        SimpleNamespace(remote_path="/reddit/file_log.json", content_hash="z" * 64),
    ]
    got = []
    monkeypatch.setattr(dp, "list_files_with_hashes", lambda dbx, d: infos)
    monkeypatch.setattr(dp, "_download_with_retry",
                        lambda dbx, remote, local: (got.append(remote), (None, 1))[1])
    result = dp._download_directory_tree(object(), "/reddit", str(tmp_path), (".md", ".json"))
    assert got == ["/reddit/a/POST_1.md", "/reddit/file_log.json"]
    assert result.downloaded == 2 and result.failed == 0
