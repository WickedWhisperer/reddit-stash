"""Items and subreddits the user never wants archived (again).

archive_exclusions.txt lives in the repository, so every workflow run, Docker run and
local run sees the same list. One entry per line:

    abc123          # a post or comment id
    r/SomeSub       # every item from that subreddit
"""
from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Set, Tuple

DEFAULT_PATH = Path(__file__).resolve().parent.parent / "archive_exclusions.txt"

_lock = threading.Lock()
_cache: dict = {}


def exclusions_path() -> Path:
    return Path(os.environ.get("ARCHIVE_EXCLUSIONS_FILE") or DEFAULT_PATH)


def parse_exclusions(text: str) -> Tuple[Set[str], Set[str]]:
    """Return (item ids, lower-cased subreddit names)."""
    ids: Set[str] = set()
    subs: Set[str] = set()
    for raw in text.splitlines():
        entry = raw.split("#", 1)[0].strip()
        if not entry:
            continue
        if entry.lower().startswith("r/"):
            name = entry[2:].strip().strip("/")
            if name:
                subs.add(name.lower())
        else:
            ids.add(entry)
    return ids, subs


def load_exclusions() -> Tuple[Set[str], Set[str]]:
    path = exclusions_path()
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return set(), set()
    with _lock:
        cached = _cache.get(str(path))
        if cached and cached[0] == mtime:
            return cached[1]
        try:
            parsed = parse_exclusions(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError):
            return set(), set()
        _cache[str(path)] = (mtime, parsed)
        return parsed


def is_excluded(item_id: str, subreddit: str = "") -> bool:
    ids, subs = load_exclusions()
    return str(item_id) in ids or str(subreddit or "").lower().lstrip("/").removeprefix("r/") in subs


def add_exclusions(entries, path: Path | None = None) -> int:
    """Append entries that are not already listed. Returns how many were added."""
    target = Path(path) if path else exclusions_path()
    existing = target.read_text(encoding="utf-8") if target.exists() else ""
    have_ids, have_subs = parse_exclusions(existing)
    added = []
    for entry in entries:
        entry = str(entry).strip()
        if not entry:
            continue
        if entry.lower().startswith("r/"):
            if entry[2:].lower() in have_subs:
                continue
            have_subs.add(entry[2:].lower())
        else:
            if entry in have_ids:
                continue
            have_ids.add(entry)
        added.append(entry)
    if added:
        prefix = "" if (not existing or existing.endswith("\n")) else "\n"
        with open(target, "a", encoding="utf-8") as fh:
            fh.write(prefix + "\n".join(added) + "\n")
    return len(added)
