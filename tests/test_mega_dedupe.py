import pytest

import mega_dedupe_remote as dd


def e(path, size=10):
    return {"Path": path, "Size": size}


def test_same_media_name_and_size_in_two_folders_is_a_candidate():
    groups = dd.group_candidates([e("a/pic.jpg"), e("b/pic.jpg"), e("c/other.jpg")])
    assert list(groups) == [("pic.jpg", 10)]
    assert len(groups[("pic.jpg", 10)]) == 2


def test_different_size_is_not_a_candidate():
    assert dd.group_candidates([e("a/pic.jpg", 10), e("b/pic.jpg", 11)]) == {}


@pytest.mark.parametrize("name", [
    "POST_abc.md", "file_log.json", "media_manifest.json", "media_usage.sqlite3", "saved_posts.csv",
])
def test_bookkeeping_and_markdown_are_never_candidates(name):
    assert dd.group_candidates([e(f"a/{name}"), e(f"b/{name}")]) == {}


def test_staging_and_gdpr_folders_are_ignored():
    assert dd.group_candidates([e(".reddit-stash-staging/x.jpg"), e("a/x.jpg")]) == {}
    assert dd.group_candidates([e("gdpr_data/x.jpg"), e("a/x.jpg")]) == {}


def test_apply_with_skip_verify_is_refused(monkeypatch):
    monkeypatch.setattr("sys.argv", ["dedupe", "mega:reddit", "--apply", "--skip-verify"])
    with pytest.raises(SystemExit) as exc:
        dd.main()
    assert exc.value.code == 2
