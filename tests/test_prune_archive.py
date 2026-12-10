import json
from types import SimpleNamespace

import prune_archive as pa
from utils import exclusions as ex


ENTRIES = [
    ("pics/POST_abc.md", 10), ("pics/abc.jpg", 100), ("pics/abc_g1.jpg", 50),
    ("pics/POST_abcd.md", 10), ("pics/abcd.jpg", 70),            # id that merely starts with "abc"
    ("pics/SAVED_POST_zzz.md", 10), ("pics/zzz.mp4", 900),
    ("dbx/POST_item/pic.jpg", 5), ("dbx/POST_item.md", 3),        # per-item layout (Dropbox)
    ("dbx/POST_item2/pic.jpg", 5), ("dbx/POST_item2.md", 3),
    ("other/COMMENT_c1.md", 2), ("file_log.json", 1), (".reddit-stash-staging/x.md", 1),
]


def paths(plan):
    return set(plan.delete)


def test_by_id_flat_layout_does_not_touch_similar_ids():
    plan = pa.plan_deletions(ENTRIES, ids=["abc"])
    assert paths(plan) == {"pics/POST_abc.md", "pics/abc.jpg", "pics/abc_g1.jpg"}
    assert plan.matched_ids == {"abc"} and plan.bytes_total == 160


def test_by_id_per_item_layout():
    plan = pa.plan_deletions(ENTRIES, ids=["item"])
    assert paths(plan) == {"dbx/POST_item.md", "dbx/POST_item/pic.jpg"}


def test_media_only_keeps_markdown():
    plan = pa.plan_deletions(ENTRIES, ids=["abc"], media_only=True)
    assert paths(plan) == {"pics/abc.jpg", "pics/abc_g1.jpg"}


def test_subreddit_all_and_media_only_case_insensitive_and_r_prefix():
    all_ = pa.plan_deletions(ENTRIES, subreddit="R/PICS")
    assert all(p.startswith("pics/") for p in all_.delete) and len(all_.delete) == 7
    media = pa.plan_deletions(ENTRIES, subreddit="pics", media_only=True)
    assert all(not p.endswith(".md") for p in media.delete) and len(media.delete) == 4


def test_log_and_hidden_staging_files_are_never_selected():
    plan = pa.plan_deletions(ENTRIES, ids=["x"], subreddit="pics")
    assert "file_log.json" not in plan.delete
    assert not any(p.startswith(".") for p in pa.plan_deletions(ENTRIES, subreddit=".reddit-stash-staging").delete)


def test_unknown_id_matches_nothing():
    plan = pa.plan_deletions(ENTRIES, ids=["nope"])
    assert plan.delete == [] and plan.matched_ids == set()


def test_prune_log_by_id_and_subreddit():
    log = {
        "abc-pics-Submission-POST": {"id": "abc", "subreddit": "pics"},
        "q-pics-Submission-POST": {"id": "q", "subreddit": "pics"},
        "w-Other-Submission-POST": {"id": "w", "subreddit": "Other"},
    }
    assert set(pa.prune_log(log, ids=["abc"], subreddit=None)) == {"q-pics-Submission-POST", "w-Other-Submission-POST"}
    assert set(pa.prune_log(log, ids=[], subreddit="PICS")) == {"w-Other-Submission-POST"}


class FakeProvider:
    def __init__(self, fail=()):
        self.deleted, self.fail = [], set(fail)

    def delete_file(self, path):
        if path in self.fail:
            raise RuntimeError("denied")
        self.deleted.append(path)
        return True


def test_execute_reports_failures_and_keeps_going():
    plan = pa.Plan(delete=["a/1.jpg", "a/2.jpg", "a/3.jpg"])
    prov = FakeProvider(fail={"/reddit/a/2.jpg"})
    failures = pa.execute(prov, "/reddit", plan, log=lambda m: None)
    assert prov.deleted == ["/reddit/a/1.jpg", "/reddit/a/3.jpg"]
    assert len(failures) == 1 and "a/2.jpg" in failures[0]


def test_update_remote_log_edits_and_reuploads(tmp_path):
    log = {"abc-pics-Submission-POST": {"id": "abc", "subreddit": "pics"}, "k-x-Submission-POST": {"id": "k", "subreddit": "x"}}
    uploaded = {}

    class P:
        def download_file(self, remote, local):
            open(local, "w").write(json.dumps(log))

        def upload_file(self, local, remote):
            uploaded["remote"], uploaded["data"] = remote, json.load(open(local))

    n = pa.update_remote_log(P(), "/reddit", ["abc"], None, log=lambda m: None)
    assert n == 1 and uploaded["remote"] == "/reddit/file_log.json"
    assert list(uploaded["data"]) == ["k-x-Submission-POST"]


def test_update_remote_log_refuses_non_dict(tmp_path):
    class P:
        def download_file(self, remote, local):
            open(local, "w").write("[1,2]")

        def upload_file(self, *a):
            raise AssertionError("must not upload")

    try:
        pa.update_remote_log(P(), "/reddit", ["a"], None, log=lambda m: None)
    except RuntimeError as exc:
        assert "refusing" in str(exc)
    else:
        raise AssertionError("expected RuntimeError")


# ---- exclusions -------------------------------------------------------------

def test_exclusions_parse_and_match(tmp_path, monkeypatch):
    f = tmp_path / "ex.txt"
    f.write_text("# c\nabc123  # inline\n\nr/SomeSub\n", encoding="utf-8")
    monkeypatch.setenv("ARCHIVE_EXCLUSIONS_FILE", str(f))
    assert ex.is_excluded("abc123", "x") and ex.is_excluded("zzz", "somesub") and ex.is_excluded("zzz", "r/SOMESUB")
    assert not ex.is_excluded("other", "pics")


def test_add_exclusions_is_idempotent(tmp_path):
    f = tmp_path / "ex.txt"
    f.write_text("abc", encoding="utf-8")  # no trailing newline
    assert ex.add_exclusions(["abc", "def", "r/Sub", "R/sub"], path=f) == 2
    assert ex.add_exclusions(["def"], path=f) == 0
    assert f.read_text().splitlines() == ["abc", "def", "r/Sub"]


def test_scraper_skips_excluded_items(tmp_path, monkeypatch):
    from utils.file_operations import save_to_file
    from utils.save_result import SaveStatus

    f = tmp_path / "ex.txt"
    f.write_text("abc123\n", encoding="utf-8")
    monkeypatch.setenv("ARCHIVE_EXCLUSIONS_FILE", str(f))
    content = SimpleNamespace(id="abc123", subreddit=SimpleNamespace(display_name="pics"))
    called = []
    result = save_to_file(content, str(tmp_path / "pics" / "POST_abc123.md"),
                          lambda *a, **k: called.append(1), set(), {}, str(tmp_path), set(), category="POST")
    assert result.status == SaveStatus.SKIPPED and not called
    assert not (tmp_path / "pics" / "POST_abc123.md").exists()
