"""Delete unwanted posts, comments and media from the cloud archive.

Report only unless --apply is given. Works on the remote listing, so nothing has to be
downloaded first. Select what to delete with --ids and/or --subreddit:

    python prune_archive.py --ids abc123,def456              # Markdown + media of those items
    python prune_archive.py --ids abc123 --media-only        # keep the Markdown, drop media
    python prune_archive.py --subreddit SomeSub --media-only # all media of a subreddit
    python prune_archive.py --subreddit SomeSub --apply --exclude

--exclude adds the ids (or r/<subreddit>) to archive_exclusions.txt so the scraper never
archives them again, and removes them from file_log.json. Without it a deleted item that
is still saved/upvoted on Reddit would be archived again on the next run.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import tempfile
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence

from utils.archive_index import CATEGORY_PREFIXES
from utils.exclusions import add_exclusions

LOG_NAME = "file_log.json"
DEFAULT_MAX_FILES = 500


@dataclass
class Plan:
    delete: List[str] = field(default_factory=list)       # paths relative to the archive root
    bytes_total: int = 0
    matched_ids: set = field(default_factory=set)


def _is_markdown(rel: str) -> bool:
    return rel.lower().endswith(".md")


def _md_item_id(name: str) -> Optional[str]:
    stem = os.path.splitext(name)[0]
    for prefix in CATEGORY_PREFIXES:
        if stem.startswith(prefix):
            return stem[len(prefix):]
    return None


def plan_deletions(
    entries: Iterable[tuple],
    *,
    ids: Sequence[str] = (),
    subreddit: Optional[str] = None,
    media_only: bool = False,
) -> Plan:
    """entries: (relative_path, size). Pure function so it can be tested without a cloud."""
    id_set = {i.strip() for i in ids if i.strip()}
    sub = subreddit.strip().strip("/").lower().removeprefix("r/") if subreddit else None
    plan = Plan()
    for rel, size in entries:
        rel = rel.replace("\\", "/").strip("/")
        if rel in {LOG_NAME} or rel.startswith(".") or "/." in rel:
            continue
        parts = rel.split("/")
        name = parts[-1]
        take = False
        if sub and parts[0].lower() == sub:
            take = True
        if id_set and not take:
            md_id = _md_item_id(name) if _is_markdown(name) else None
            if md_id in id_set:
                take = True
                plan.matched_ids.add(md_id)
            else:
                stem = os.path.splitext(name)[0]
                for item_id in ([] if _is_markdown(name) else id_set):
                    # flat layout: <id>.<ext>, <id>_<media>.<ext>; per-item layout: <Category>_<id>/...
                    if stem == item_id or stem.startswith(item_id + "_"):
                        take = True
                    elif any(d.endswith("_" + item_id) and _md_item_id(d + ".md") == item_id for d in parts[:-1]):
                        take = True
                    if take:
                        plan.matched_ids.add(item_id)
                        break
        if not take:
            continue
        if media_only and _is_markdown(name):
            continue
        plan.delete.append(rel)
        plan.bytes_total += int(size or 0)
    plan.delete.sort()
    return plan


def prune_log(log: Dict[str, dict], *, ids: Sequence[str], subreddit: Optional[str]) -> Dict[str, dict]:
    """Return the file_log without the entries of the removed items/subreddit."""
    id_set = {i.strip() for i in ids if i.strip()}
    sub = subreddit.strip().strip("/").lower().removeprefix("r/") if subreddit else None
    kept = {}
    for key, info in log.items():
        item_id = str(info.get("id", "")) if isinstance(info, dict) else ""
        info_sub = str(info.get("subreddit", "")).lower() if isinstance(info, dict) else ""
        if item_id in id_set or (sub and info_sub == sub):
            continue
        kept[key] = info
    return kept


def _rel_to_root(remote_path: str, remote_dir: str) -> str:
    path = remote_path.replace("\\", "/").lstrip("/")
    root = remote_dir.replace("\\", "/").strip("/")
    if root and path.lower().startswith(root.lower() + "/"):
        return path[len(root) + 1:]
    return path


def execute(provider, remote_dir: str, plan: Plan, *, log=print) -> List[str]:
    """Delete the planned files. Returns the list of failure messages."""
    failures: List[str] = []
    root = remote_dir.rstrip("/")
    for i, rel in enumerate(plan.delete, 1):
        remote_path = f"{root}/{rel}" if root else rel
        try:
            provider.delete_file(remote_path)
        except Exception as exc:
            failures.append(f"{rel}: {exc}")
            log(f"  FAILED {rel}: {exc}")
        if i % 100 == 0:
            log(f"  deleted {i}/{len(plan.delete)}")
    return failures


def update_remote_log(provider, remote_dir: str, ids: Sequence[str], subreddit: Optional[str], *, log=print) -> int:
    """Remove the deleted items from the remote file_log.json. Returns entries removed."""
    import json

    remote_log = f"{remote_dir.rstrip('/')}/{LOG_NAME}" if remote_dir else LOG_NAME
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, LOG_NAME)
        provider.download_file(remote_log, local)
        with open(local, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise RuntimeError("file_log.json has an unexpected format; refusing to edit it")
        kept = prune_log(data, ids=ids, subreddit=subreddit)
        removed = len(data) - len(kept)
        if removed:
            with open(local, "w", encoding="utf-8") as fh:
                json.dump(kept, fh, indent=2)
            provider.upload_file(local, remote_log)
        log(f"file_log.json: removed {removed} entr{'y' if removed == 1 else 'ies'}.")
        return removed


def _parse_ids(values: Optional[Sequence[str]]) -> List[str]:
    out: List[str] = []
    for value in values or []:
        out.extend(p for p in re.split(r"[\s,]+", value) if p)
    return out


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ids", action="append", help="post/comment ids, comma or space separated")
    parser.add_argument("--subreddit", help="every item in this subreddit folder")
    parser.add_argument("--media-only", action="store_true", help="keep the Markdown, delete only media files")
    parser.add_argument("--exclude", action="store_true",
                        help="also stop the scraper archiving these again and drop them from file_log.json")
    parser.add_argument("--apply", action="store_true", help="really delete (default: report only)")
    parser.add_argument("--max-files", type=int, default=DEFAULT_MAX_FILES,
                        help=f"refuse to delete more files than this in one run (default {DEFAULT_MAX_FILES})")
    args = parser.parse_args(argv)

    ids = _parse_ids(args.ids)
    if not ids and not args.subreddit:
        parser.error("give --ids and/or --subreddit")
    if args.exclude and args.media_only:
        parser.error("--exclude removes the item from the archive; it cannot be combined with --media-only")

    from storage_utils import _connect, _remote_root_for
    from utils.storage.factory import get_storage_provider, load_storage_config

    config = load_storage_config()
    provider = get_storage_provider(config)
    if provider is None:
        print("No storage provider configured.")
        return 1
    _connect(provider)
    remote_dir = _remote_root_for(config.provider.value)

    print(f"Listing {provider.get_provider_name()} archive {remote_dir or '/'} ...")
    entries = [(_rel_to_root(i.remote_path, remote_dir), i.size_bytes) for i in provider.list_files(remote_dir)]
    plan = plan_deletions(entries, ids=ids, subreddit=args.subreddit, media_only=args.media_only)

    missing = sorted(set(ids) - plan.matched_ids) if ids and not args.subreddit else []
    print(f"{len(plan.delete)} file(s), {plan.bytes_total / 1024 / 1024:.1f} MiB match.")
    for rel in plan.delete[:50]:
        print(f"  {rel}")
    if len(plan.delete) > 50:
        print(f"  ... and {len(plan.delete) - 50} more")
    if missing:
        print(f"No files found for id(s): {', '.join(missing)}")

    if not args.apply:
        print("Report only. Re-run with --apply to delete.")
        return 0
    if len(plan.delete) > args.max_files:
        print(f"Refusing to delete {len(plan.delete)} files (limit {args.max_files}). "
              f"Narrow the selection or raise --max-files.")
        return 2

    failures = execute(provider, remote_dir, plan)
    if failures:
        print(f"{len(failures)} deletion(s) failed; file_log.json and exclusions were NOT changed.")
        return 1
    if not args.media_only:
        update_remote_log(provider, remote_dir, ids, args.subreddit)
    if args.exclude:
        entries_to_exclude = list(ids) + ([f"r/{args.subreddit.strip('/').lower().removeprefix('r/')}"] if args.subreddit else [])
        added = add_exclusions(entries_to_exclude)
        print(f"archive_exclusions.txt: added {added} entr{'y' if added == 1 else 'ies'}. Commit this file to keep it.")
    print("Done.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
