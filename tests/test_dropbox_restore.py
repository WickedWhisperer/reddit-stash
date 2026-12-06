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
