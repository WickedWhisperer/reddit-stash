import os
from types import SimpleNamespace

from utils.file_operations import save_to_file
from utils.save_result import SaveStatus


def _content():
    return SimpleNamespace(id="abc123", subreddit=SimpleNamespace(display_name="test"))


def test_save_function_sees_final_path_as_handle_name(tmp_path):
    seen = {}

    def save_function(content, handle, unsave=False, ignore_tls_errors=None):
        seen["name"] = handle.name
        handle.write("héllo\n")

    dest = tmp_path / "test" / "POST_abc123.md"
    log, existing = {}, set()
    result = save_to_file(_content(), str(dest), save_function, existing, log,
                          str(tmp_path), set(), category="POST")

    assert result.status == SaveStatus.SAVED, result
    assert isinstance(seen["name"], str) and seen["name"] == str(dest)
    assert dest.read_text(encoding="utf-8") == "héllo\n"
    assert not [p for p in os.listdir(dest.parent) if p.endswith(".part")]


def test_media_dir_helper_accepts_the_handle_name(tmp_path):
    from utils.save_utils import _resolve_media_save_dir

    def save_function(content, handle, unsave=False, ignore_tls_errors=None):
        d = _resolve_media_save_dir(handle.name)  # raised TypeError when name was an int fd
        assert os.path.isdir(d)

    dest = tmp_path / "test" / "POST_abc123.md"
    result = save_to_file(_content(), str(dest), save_function, set(), {},
                          str(tmp_path), set(), category="POST")
    assert result.status == SaveStatus.SAVED, result
