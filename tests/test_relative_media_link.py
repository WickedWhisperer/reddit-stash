import os
import tempfile
from types import SimpleNamespace

from utils.save_utils import _relative_media_link


def _md(path):
    return SimpleNamespace(name=path)


def test_link_is_relative_to_the_markdown_file():
    with tempfile.TemporaryDirectory() as root:
        md = os.path.join(root, "AskReddit", "POST_abc", "POST_abc.md")
        media = os.path.join(root, "AskReddit", "POST_abc", "media", "001.jpg")
        assert _relative_media_link(_md(md), media) == "media/001.jpg"


def test_link_to_a_sibling_folder_uses_parent_segments_not_an_absolute_path():
    with tempfile.TemporaryDirectory() as root:
        md = os.path.join(root, "sub", "POST_abc.md")
        media = os.path.join(root, "media", "pic.png")
        link = _relative_media_link(_md(md), media)
        assert link == "../media/pic.png"
        assert not os.path.isabs(link) and root not in link


def test_link_never_contains_backslashes():
    assert "\\" not in _relative_media_link(_md("a/b/c.md"), "a/b/media/x.jpg")


def test_unusable_inputs_fall_back_to_the_path_instead_of_crashing():
    assert _relative_media_link(object(), "x/y.jpg") == "x/y.jpg"
