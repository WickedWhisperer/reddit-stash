import os

import media_repair as mr

HEAD = "id: abc\n---\n\n# Title\n\n**Upvotes:** 1 | **Permalink:** [Link](x)\n\n"
TAIL = "\n\n## Comments:\n\n*none*\n"


def _post(tmp_path, block, name="POST_abc.md", sub="pics"):
    d = tmp_path / sub
    d.mkdir(exist_ok=True)
    p = d / name
    p.write_text(HEAD + "\n\n---\n\n" + block + TAIL, encoding="utf-8")
    return str(p)


def test_remote_image_without_original_marker_is_a_finding(tmp_path):
    p = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    (f,) = mr.scan_archive(str(tmp_path))
    assert (f.item_id, f.media_type, f.reason) == ("abc", "images", "remote_link")


def test_downloaded_image_is_not_a_finding(tmp_path):
    p = _post(tmp_path, "![Image](abc.jpg)\n**Original Image URL:** [Link](https://i.redd.it/a.jpg)\n")
    (tmp_path / "pics" / "abc.jpg").write_bytes(b"x")
    assert mr.scan_archive(str(tmp_path)) == []


def test_relative_link_to_missing_file_is_a_finding(tmp_path):
    _post(tmp_path, "![Image](abc.jpg)\n**Original Image URL:** [Link](https://i.redd.it/a.jpg)\n")
    (f,) = mr.scan_archive(str(tmp_path))
    assert f.reason == "missing_file" and f.media_type == "images"


def test_video_fallback_and_gallery(tmp_path):
    _post(tmp_path, "**Video:** [Link](https://v.redd.it/zzz)\n")
    _post(tmp_path, "**Gallery (2 images)**\n\n![Gallery Image 1](g1.jpg)\n\n![Gallery Image 2](https://i.redd.it/g2.jpg)\n",
          name="SAVED_POST_gal.md")
    found = {(f.item_id, f.media_type, f.reason) for f in mr.scan_archive(str(tmp_path))}
    assert ("abc", "videos", "remote_link") in found
    assert ("gal", "images", "missing_file") in found and ("gal", "images", "remote_link") in found


def test_self_posts_and_comment_files_are_ignored(tmp_path):
    d = tmp_path / "x"
    d.mkdir()
    (d / "POST_s.md").write_text(HEAD + "just text, no separator" + TAIL)
    (d / "COMMENT_c.md").write_text(HEAD + "\n\n---\n\n![Image](https://i.redd.it/a.jpg)\n" + TAIL)
    assert mr.scan_archive(str(tmp_path)) == []


def test_dry_run_changes_nothing(tmp_path):
    p = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    before = open(p).read()
    s = mr.repair_archive(str(tmp_path), apply=False, enabled_types={"images": True, "videos": False}, log=lambda m: None)
    assert open(p).read() == before and s.repaired == 0 and len(s.findings) == 1


def test_apply_rewrites_only_the_media_block_and_other_types_are_skipped(tmp_path):
    img = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    vid = _post(tmp_path, "**Video:** [Link](https://v.redd.it/z)\n", name="POST_vid.md")
    vid_before = open(vid).read()

    def fake_redownload(submission, md_path, cfg):
        open(os.path.join(os.path.dirname(md_path), "abc.jpg"), "wb").write(b"img")
        return "![Image](abc.jpg)\n**Original Image URL:** [Link](https://i.redd.it/a.jpg)\n"

    s = mr.repair_archive(str(tmp_path), apply=True, enabled_types={"images": True, "videos": False},
                          get_submission=lambda i: object(), redownload=fake_redownload, log=lambda m: None)
    text = open(img).read()
    assert s.repaired == 1 and s.failed == 0 and s.not_for_this_cloud == 1
    assert text.startswith(HEAD) and text.endswith(TAIL) and "![Image](abc.jpg)" in text
    assert open(vid).read() == vid_before
    assert not [n for n in os.listdir(tmp_path / "pics") if n.endswith(".part")]
    assert mr.scan_archive(str(tmp_path / "pics")) and True  # video post still reported


def test_failed_download_leaves_file_untouched_and_is_counted(tmp_path):
    p = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    before = open(p).read()
    s = mr.repair_archive(str(tmp_path), apply=True, enabled_types={"images": True, "videos": True},
                          get_submission=lambda i: object(),
                          redownload=lambda *a: "![Image](https://i.redd.it/a.jpg)\n", log=lambda m: None)
    assert open(p).read() == before and s.unchanged == 1 and s.repaired == 0


def test_api_error_is_a_failure_not_a_crash(tmp_path):
    _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")

    def boom(item_id):
        raise RuntimeError("404")

    s = mr.repair_archive(str(tmp_path), apply=True, enabled_types={"images": True, "videos": True},
                          get_submission=boom, log=lambda m: None)
    assert s.failed == 1 and "404" in s.errors[0]


def test_subreddit_filter_and_limit(tmp_path):
    _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n", sub="a")
    _post(tmp_path, "![Image](https://i.redd.it/b.jpg)\n", sub="b")
    assert len(mr.scan_archive(str(tmp_path), "a")) == 1
    s = mr.repair_archive(str(tmp_path), apply=False, enabled_types={"images": True}, limit=1, log=lambda m: None)
    assert len(s.findings) == 2


def test_default_redownload_uses_real_media_step_and_relative_link(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from utils import save_utils

    p = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    monkeypatch.setattr(save_utils, "_active_storage_provider", lambda: "mega")

    def fake_download(url, save_dir, sid, ignore_tls=None):
        path = os.path.join(save_dir, f"{sid}.jpg")
        open(path, "wb").write(b"img")
        return path, 3

    monkeypatch.setattr(save_utils, "download_image", fake_download)
    cfg = SimpleNamespace(is_images_enabled=lambda: True, is_videos_enabled=lambda: True,
                          is_albums_enabled=lambda: True, max_concurrent_downloads=lambda: 1)
    sub = SimpleNamespace(id="abc", url="https://i.redd.it/a.jpg", is_gallery=False, permalink="/r/x/1")
    s = mr.repair_archive(str(tmp_path), apply=True, enabled_types={"images": True},
                          get_submission=lambda i: sub, media_config=cfg, log=lambda m: None)
    assert s.repaired == 1, s
    assert "![Image](abc.jpg)" in open(p).read()
    assert (tmp_path / "pics" / "abc.jpg").exists()


def test_changed_list_has_markdown_and_new_media_only(tmp_path):
    p = _post(tmp_path, "![Image](https://i.redd.it/a.jpg)\n")
    _post(tmp_path, "![Image](https://i.redd.it/b.jpg)\n", name="POST_other.md")  # not repaired (limit)

    def fake(submission, md_path, cfg):
        open(os.path.join(os.path.dirname(md_path), "abc.jpg"), "wb").write(b"img")
        return "![Image](abc.jpg)\n**Original Image URL:** [Link](https://i.redd.it/a.jpg)\n"

    s = mr.repair_archive(str(tmp_path), apply=True, enabled_types={"images": True}, limit=1,
                          get_submission=lambda i: object(), redownload=fake, log=lambda m: None)
    rels = sorted(os.path.relpath(c, tmp_path) for c in s.changed)
    assert rels == [os.path.join("pics", "POST_abc.md"), os.path.join("pics", "abc.jpg")]
