"""Find archived posts whose media is missing and download it again.

An item is logged as archived even when its media download failed (timeout, 403, daily
quota, a type switched off for this cloud). The Markdown then holds a remote link or a
link to a file that does not exist. This tool lists those posts and, with --apply, fetches
the media again and rewrites only the media section of the Markdown file.

Typical use (the "Repair missing media" workflow does exactly this):
    python storage_utils.py --download --check-type MARKDOWN
    python media_repair.py                  # report only
    python media_repair.py --apply --changed-list changed.txt
    python storage_utils.py --upload --only-from changed.txt

Only link posts and galleries are handled (the "POST" categories). Media types that are
switched off in the active settings file (download_images / download_videos) are reported
but never downloaded, so the Dropbox archive stays images-only and MEGA videos-only.
"""
from __future__ import annotations

import argparse
import io
import os
import re
import sys
import tempfile
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional

SUBMISSION_PREFIXES = ("POST_", "SAVED_POST_", "UPVOTE_POST_", "GDPR_POST_")
COMMENTS_MARK = "\n\n## Comments:\n\n"
BLOCK_START = "\n\n---\n\n"

_IMAGE_LINK = re.compile(r"^!\[(Image|Gallery Image \d+)\]\(([^)\s]+)\)\s*$")
_VIDEO_LINK = re.compile(r"^\*\*Video(?: \(download disabled\))?:\*\*\s*\[([^\]]*)\]\(([^)\s]+)\)\s*$")


def _is_remote(target: str) -> bool:
    return target.lower().startswith(("http://", "https://"))


@dataclass
class Finding:
    md_path: str
    item_id: str
    media_type: str  # "images" or "videos"
    reason: str      # "remote_link" or "missing_file"
    detail: str


@dataclass
class RepairSummary:
    findings: List[Finding] = field(default_factory=list)
    repaired: int = 0
    unchanged: int = 0
    failed: int = 0
    not_for_this_cloud: int = 0
    errors: List[str] = field(default_factory=list)
    changed: List[str] = field(default_factory=list)  # absolute paths written or downloaded


def split_media_block(text: str):
    """Return (head, block, tail) around the media section of a link post, or None."""
    end = text.find(COMMENTS_MARK)
    if end == -1:
        return None
    start = text.rfind(BLOCK_START, 0, end)
    if start == -1:
        return None
    start += len(BLOCK_START)
    return text[:start], text[start:end], text[end:]


def find_missing_in_block(block: str, md_path: str) -> List[Finding]:
    item_id = _item_id_from_path(md_path)
    base = os.path.dirname(os.path.abspath(md_path))
    lines = block.splitlines()
    has_original_image = any(l.startswith("**Original Image URL:**") for l in lines)
    has_original_video = any(l.startswith("**Original Video URL:**") for l in lines)
    found: List[Finding] = []
    for line in lines:
        m = _IMAGE_LINK.match(line.strip())
        if m:
            target = m.group(2)
            if _is_remote(target):
                # A downloaded image is followed by "Original Image URL"; a gallery never is.
                if m.group(1).startswith("Gallery") or not has_original_image:
                    found.append(Finding(md_path, item_id, "images", "remote_link", target))
            elif not os.path.exists(os.path.normpath(os.path.join(base, target))):
                found.append(Finding(md_path, item_id, "images", "missing_file", target))
            continue
        m = _VIDEO_LINK.match(line.strip())
        if m:
            target = m.group(2)
            if _is_remote(target):
                if not has_original_video:
                    found.append(Finding(md_path, item_id, "videos", "remote_link", target))
            elif not os.path.exists(os.path.normpath(os.path.join(base, target))):
                found.append(Finding(md_path, item_id, "videos", "missing_file", target))
    return found


def _item_id_from_path(md_path: str) -> str:
    stem = os.path.splitext(os.path.basename(md_path))[0]
    for prefix in SUBMISSION_PREFIXES:
        if stem.startswith(prefix):
            return stem[len(prefix):]
    return stem


def iter_submission_files(archive_dir: str, subreddit: Optional[str] = None) -> Iterable[str]:
    for root, _dirs, files in os.walk(archive_dir):
        for name in sorted(files):
            if name.endswith(".md") and name.startswith(SUBMISSION_PREFIXES):
                path = os.path.join(root, name)
                if subreddit:
                    rel = os.path.relpath(path, archive_dir).replace("\\", "/")
                    if rel.split("/")[0].lower() != subreddit.lower():
                        continue
                yield path


def scan_archive(archive_dir: str, subreddit: Optional[str] = None) -> List[Finding]:
    findings: List[Finding] = []
    for path in iter_submission_files(archive_dir, subreddit):
        try:
            with open(path, encoding="utf-8") as fh:
                text = fh.read()
        except (OSError, UnicodeDecodeError):
            continue
        parts = split_media_block(text)
        if parts:
            findings.extend(find_missing_in_block(parts[1], path))
    return findings


def block_has_progress(old_block: str, new_block: str, md_path: str) -> bool:
    """True if the new block links at least one file that exists on disk and differs from the old."""
    if new_block.strip() == old_block.strip():
        return False
    base = os.path.dirname(os.path.abspath(md_path))
    for line in new_block.splitlines():
        for target in re.findall(r"\]\(([^)\s]+)\)", line):
            if not _is_remote(target) and os.path.exists(os.path.normpath(os.path.join(base, target))):
                return True
    return False


class _NamedBuffer(io.StringIO):
    def __init__(self, name: str):
        super().__init__()
        self._name = name

    @property
    def name(self):
        return self._name


def _atomic_write(path: str, text: str) -> None:
    directory = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=os.path.basename(path) + ".", suffix=".part", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def default_redownload(submission, md_path: str, media_config) -> str:
    """Run the normal media step for one post and return the new Markdown block."""
    from utils import save_utils

    buffer = _NamedBuffer(md_path)
    save_dir = save_utils._resolve_media_save_dir(md_path)
    save_utils._save_submission_media(submission, buffer, False, media_config, save_dir, None, False)
    return buffer.getvalue()


def repair_archive(
    archive_dir: str,
    *,
    apply: bool,
    enabled_types: Dict[str, bool],
    get_submission: Optional[Callable[[str], object]] = None,
    redownload: Callable = default_redownload,
    media_config=None,
    subreddit: Optional[str] = None,
    limit: Optional[int] = None,
    log: Callable[[str], None] = print,
) -> RepairSummary:
    summary = RepairSummary()
    by_file: Dict[str, List[Finding]] = {}
    for finding in scan_archive(archive_dir, subreddit):
        summary.findings.append(finding)
        by_file.setdefault(finding.md_path, []).append(finding)

    todo = []
    for md_path, items in by_file.items():
        wanted = [f for f in items if enabled_types.get(f.media_type)]
        if not wanted:
            summary.not_for_this_cloud += 1
            continue
        todo.append((md_path, wanted))
    if limit is not None:
        todo = todo[:limit]

    log(
        f"Found {len(by_file)} post(s) with missing media: {len(todo)} for this cloud, "
        f"{summary.not_for_this_cloud} only missing media types this cloud does not store."
    )
    if not apply:
        for md_path, items in todo:
            log(f"  {os.path.relpath(md_path, archive_dir)}: " + ", ".join(f"{i.media_type}/{i.reason}" for i in items))
        log("Dry run. Re-run with --apply to download and rewrite.")
        return summary

    for md_path, items in todo:
        rel = os.path.relpath(md_path, archive_dir)
        try:
            submission = get_submission(items[0].item_id)
            with open(md_path, encoding="utf-8", newline="") as fh:
                text = fh.read()
            parts = split_media_block(text)
            if not parts:
                summary.unchanged += 1
                continue
            head, old_block, tail = parts
            new_block = redownload(submission, md_path, media_config)
            if not block_has_progress(old_block, new_block, md_path):
                summary.unchanged += 1
                log(f"  no change: {rel}")
                continue
            _atomic_write(md_path, head + new_block + tail)
            summary.changed.append(md_path)
            base_dir = os.path.dirname(os.path.abspath(md_path))
            for target in re.findall(r"\]\(([^)\s]+)\)", new_block):
                full = os.path.normpath(os.path.join(base_dir, target))
                if not _is_remote(target) and os.path.isfile(full):
                    summary.changed.append(full)
            summary.repaired += 1
            log(f"  repaired: {rel}")
        except Exception as exc:  # one bad post must not stop the rest
            summary.failed += 1
            summary.errors.append(f"{rel}: {exc}")
            log(f"  FAILED: {rel}: {exc}")
    log(f"Repaired {summary.repaired}, unchanged {summary.unchanged}, failed {summary.failed}.")
    return summary


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="download media and rewrite Markdown (default: report only)")
    parser.add_argument("--subreddit", help="only look at this subreddit folder")
    parser.add_argument("--limit", type=int, help="repair at most this many posts per run")
    parser.add_argument("--changed-list", metavar="FILE",
                        help="write the archive-relative paths of every file written or downloaded, "
                        "for 'storage_utils.py --upload --only-from FILE'")
    args = parser.parse_args(argv)

    from storage_utils import _load_local_dir
    from utils.feature_flags import get_media_config

    archive_dir = _load_local_dir(create=False, writable=args.apply)
    media_config = get_media_config()
    enabled = {"images": bool(media_config.is_images_enabled()), "videos": bool(media_config.is_videos_enabled())}
    print(f"Archive: {archive_dir}\nMedia types stored by this cloud: "
          + ", ".join(k for k, v in enabled.items() if v))

    get_submission = None
    if args.apply:
        from reddit_stash import _build_reddit_client
        reddit = _build_reddit_client()
        get_submission = lambda item_id: reddit.submission(id=item_id)

    summary = repair_archive(
        archive_dir, apply=args.apply, enabled_types=enabled, get_submission=get_submission,
        media_config=media_config, subreddit=args.subreddit, limit=args.limit,
    )
    if args.changed_list:
        rels = sorted({os.path.relpath(p, archive_dir).replace(os.sep, "/") for p in summary.changed})
        with open(args.changed_list, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("".join(rel + "\n" for rel in rels))
        print(f"{len(rels)} changed file(s) listed in {args.changed_list}")
    for err in summary.errors[:20]:
        print(f"error: {err}", file=sys.stderr)
    return 1 if summary.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
