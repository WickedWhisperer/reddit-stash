from __future__ import annotations

"""Reliable MEGA storage backend for Reddit Stash.

MEGA (through rclone) does not expose hashes or modification times and can
contain duplicate files with the same path.  Therefore this provider does
not rely on rclone's normal destination comparison for archive correctness.
Instead it keeps a small remote content manifest and replaces files through a
staging path so a failed upload cannot create a new committed file_log.json.
"""

import configparser
import json
import os
import shutil
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Dict, List, Optional

from utils.config_paths import get_settings_file_path
from utils.storage.content_hash import compute_file_hash
from .base import StorageFileInfo, StorageProviderProtocol, SyncResult


DEFAULT_TIMEOUT = 300       # seconds, small metadata commands (listremotes, mkdir, deletefile)
LIST_TIMEOUT = 1800         # seconds, recursive lsjson of a large archive
TRANSFER_TIMEOUT = 3600     # seconds, a single file or one restore batch


# What rclone prints when a path really is missing, versus when MEGA login fails.
# go-mega reports a failed login as "Object (typically, node or user) not found",
# which a loose "not found" test would mistake for a missing file.
_MISSING_MARKERS = (
    "directory not found", "path not found", "object not found", "file not found",
    "directory does not exist", "path does not exist", "doesn't exist",
)
_LOGIN_FAILURE_MARKERS = (
    "couldn't login", "could not login", "failed to create file system",
    "typically, node or user", "invalid credentials", "wrong password",
)


def is_missing_error(detail: str) -> bool:
    """True only when rclone's error text says the remote path does not exist."""
    lowered = (detail or "").lower()
    if any(marker in lowered for marker in _LOGIN_FAILURE_MARKERS):
        return False
    return any(marker in lowered for marker in _MISSING_MARKERS)


class RcloneTimeout(RuntimeError):
    """An rclone process exceeded its time limit and was killed."""


class MegaStorageProvider(StorageProviderProtocol):
    """MEGA implementation backed by rclone with archive-safe replacement."""

    # Files restored per rclone process. Each rclone process logs in to MEGA once,
    # so batching turns thousands of logins into a handful.
    RESTORE_BATCH_SIZE = 1000

    # Uploads are batched the same way: one rclone process (one login) per batch
    # instead of 2-3 logins per file.
    UPLOAD_BATCH_FILES = 500
    UPLOAD_BATCH_BYTES = 2 * 1024 ** 3

    LEGACY_LOG_NAME = "log.json"
    CANONICAL_LOG_NAME = "file_log.json"
    MANIFEST_NAME = "media_manifest.json"
    STAGING_DIR = ".reddit-stash-staging"

    def __init__(self, mega_remote: Optional[str] = None):
        configured_remote = mega_remote or os.getenv("MEGA_REMOTE") or "mega"
        configured_remote = configured_remote.strip()
        if not configured_remote or any(char in configured_remote for char in ":/\\"):
            raise ValueError("MEGA_REMOTE must be a non-empty rclone remote name without path separators")
        self._mega_remote = configured_remote
        self._connected = False

    # ------------------------------------------------------------------
    # rclone / path helpers
    # ------------------------------------------------------------------
    def _require_rclone(self) -> None:
        if shutil.which("rclone") is None:
            raise RuntimeError(
                "rclone is not installed. Install rclone before using the MEGA provider."
            )

    def _remote_prefix(self, remote_directory: str = "") -> str:
        directory = (remote_directory or "").strip().strip("/")
        return f"{self._mega_remote}:{directory}" if directory else f"{self._mega_remote}:"

    def _remote_join(self, remote_directory: str, filename: str) -> str:
        prefix = self._remote_prefix(remote_directory)
        return f"{prefix}{filename}" if prefix.endswith(":") else f"{prefix}/{filename}"

    @staticmethod
    def _norm_rel(path: str) -> str:
        return str(path).replace(os.sep, "/").strip("/")

    @staticmethod
    def _rclone_env() -> Dict[str, str]:
        """Environment for every rclone call.

        MEGA counts the rubbish bin against the storage quota, and a replaced file
        would otherwise sit there as a second copy. Hard delete removes it for good.
        Set MEGA_KEEP_TRASH=1 to keep the old behaviour.
        """
        env = dict(os.environ)
        if env.get("MEGA_KEEP_TRASH", "").strip().lower() not in {"1", "true", "yes"}:
            env.setdefault("RCLONE_MEGA_HARD_DELETE", "true")
        return env

    def _run(
        self,
        args: list[str],
        *,
        check: bool = False,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> subprocess.CompletedProcess[str]:
        """Run rclone with captured output and a hard time limit.

        A stalled rclone process must fail the step loudly instead of hanging
        until GitHub cancels the whole job with no output.
        """
        self._require_rclone()
        try:
            proc = subprocess.run(
                ["rclone", *args],
                text=True,
                capture_output=True,
                timeout=timeout,
                env=self._rclone_env(),
            )
        except subprocess.TimeoutExpired as exc:
            raise RcloneTimeout(
                f"rclone {args[0] if args else ''} timed out after {int(timeout)}s"
            ) from exc
        if check and proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "rclone command failed")
        return proc

    def _run_streaming(self, args: list[str], *, timeout: float) -> int:
        """Run rclone with its output going straight to the console (live logs).

        Used for long transfers so progress is visible in GitHub Actions while
        the command runs. Returns the exit code; raises RcloneTimeout on timeout.
        """
        self._require_rclone()
        try:
            return subprocess.run(
                ["rclone", *args], text=True, timeout=timeout, env=self._rclone_env()
            ).returncode
        except subprocess.TimeoutExpired as exc:
            raise RcloneTimeout(
                f"rclone {args[0] if args else ''} timed out after {int(timeout)}s"
            ) from exc

    def _ensure_remote_configured(self) -> None:
        result = self._run(["listremotes"])
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()
            raise RuntimeError(
                f"Could not inspect configured rclone remotes: {detail or 'unknown error'}"
            )
        configured = {line.strip() for line in result.stdout.splitlines()}
        if f"{self._mega_remote}:" in configured:
            return

        email = os.getenv("MEGA_EMAIL")
        password = os.getenv("MEGA_PASSWORD")
        twofa = os.getenv("MEGA_2FA")
        if not email or not password:
            raise RuntimeError(
                "MEGA remote is not configured. Set MEGA_EMAIL and MEGA_PASSWORD, "
                "or create an rclone remote named 'mega'."
            )

        args = [
            "config", "create", self._mega_remote, "mega",
            "user", email, "pass", password,
        ]
        if twofa:
            args.extend(["2fa", twofa])
        args.extend([
            # Without --obscure rclone guesses whether a long alphanumeric password
            # is already obscured and may store it unchanged, which breaks login.
            "--obscure",
            "--non-interactive",
        ])
        self._run(args, check=True)

    def connect(self) -> None:
        # Check/create the rclone remote once per run, not once per file.
        if self._connected:
            return
        self._ensure_remote_configured()
        self._connected = True

    def get_provider_name(self) -> str:
        return "MEGA"

    # ------------------------------------------------------------------
    # Manifest helpers
    # ------------------------------------------------------------------
    def _load_remote_manifest(self, remote_directory: str) -> Dict[str, dict]:
        remote_path = self._remote_join(remote_directory, self.MANIFEST_NAME)
        with tempfile.TemporaryDirectory(prefix="reddit-stash-mega-manifest-") as tmp:
            local = os.path.join(tmp, self.MANIFEST_NAME)
            proc = self._run(["copyto", remote_path, local])
            if proc.returncode != 0:
                if is_missing_error(proc.stderr or proc.stdout or ""):
                    return {}
                raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "Failed to read MEGA manifest")
            try:
                with open(local, "r", encoding="utf-8") as fh:
                    payload = json.load(fh)
            except (OSError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"Invalid MEGA {self.MANIFEST_NAME}: {exc}") from exc
        files = payload.get("files", {}) if isinstance(payload, dict) else {}
        return files if isinstance(files, dict) else {}

    def _write_manifest(
        self,
        local_directory: str,
        base: Optional[Dict[str, dict]] = None,
        existing_rels: Optional[set] = None,
    ) -> str:
        """Write a manifest of the local tree, merged over ``base``.

        In LOG mode the local tree holds only newly scraped files. Building the
        manifest from it alone would drop every older entry, so entries from the
        previous remote manifest are kept when the file still exists remotely
        (``existing_rels``); local entries always win.
        """
        payload = {
            "version": 1,
            "algorithm": "blake3-or-sha256",
            "files": {},
        }
        if base:
            for rel, entry in base.items():
                if isinstance(entry, dict) and (existing_rels is None or rel in existing_rels):
                    payload["files"][rel] = entry
        root = Path(local_directory)
        for path in sorted(root.rglob("*")):
            if not path.is_file() or path.name.startswith("."):
                # Dropbox and S3 collectors also ignore dotfiles. Keep the MEGA
                # manifest aligned with what is actually transferred (including
                # the local media_usage.sqlite3 quota database).
                continue
            rel = self._norm_rel(str(path.relative_to(root)))
            if rel in {self.CANONICAL_LOG_NAME, self.LEGACY_LOG_NAME, self.MANIFEST_NAME}:
                continue
            if rel.startswith(self.STAGING_DIR + "/"):
                continue
            payload["files"][rel] = {
                "hash": compute_file_hash(str(path)),
                "size": path.stat().st_size,
            }

        fd, temp_path = tempfile.mkstemp(prefix="reddit-stash-manifest-", suffix=".json")
        os.close(fd)
        with open(temp_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.write("\n")
        return temp_path

    # ------------------------------------------------------------------
    # Remote listing / duplicate-safe replacement
    # ------------------------------------------------------------------
    def _lsjson_entries(self, remote_directory: str, *, recursive: bool) -> List[dict]:
        """Raw rclone lsjson entries; [] only for a confirmed missing directory."""
        remote_spec = self._remote_prefix(remote_directory)
        args = ["lsjson", remote_spec]
        if recursive:
            args.append("--recursive")
        proc = self._run(args, timeout=LIST_TIMEOUT)
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or "").strip()
            if is_missing_error(detail):
                return []
            raise RuntimeError(
                f"rclone lsjson failed for {remote_spec!r} (exit {proc.returncode}): "
                f"{detail or 'no error text returned'}"
            )
        try:
            entries = json.loads(proc.stdout or "[]")
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"rclone returned invalid JSON for {remote_spec!r}: {exc}") from exc
        if not isinstance(entries, list):
            raise RuntimeError(
                f"rclone lsjson returned {type(entries).__name__}, expected a JSON list"
            )
        return entries

    def list_files(self, remote_directory: str, recursive: bool = True) -> List[StorageFileInfo]:
        """List files; return [] only for a confirmed missing remote directory.

        ``recursive=False`` lists a single directory level (cheap on a large archive).
        """
        entries = self._lsjson_entries(remote_directory, recursive=recursive)

        prefix = self._norm_rel(remote_directory)
        files: List[StorageFileInfo] = []
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                raise RuntimeError(f"Invalid rclone listing entry {index}: expected an object")
            if entry.get("IsDir"):
                continue
            rel_path = self._norm_rel(entry.get("Path") or entry.get("Name") or "")
            if not rel_path:
                continue
            try:
                size = int(entry.get("Size") or 0)
            except (TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid size in rclone listing entry {rel_path!r}") from exc
            remote_path = f"{prefix}/{rel_path}" if prefix else rel_path
            files.append(StorageFileInfo(
                remote_path=remote_path,
                content_hash=None,
                size_bytes=size,
                last_modified=entry.get("ModTime"),
            ))
        return files

    def _remote_matches(self, remote_directory: str, relative_path: str) -> List[StorageFileInfo]:
        """Return all remote nodes matching one exact relative path under a directory."""
        prefix = self._norm_rel(remote_directory)
        target = self._norm_rel(relative_path)
        expected = f"{prefix}/{target}" if prefix else target
        # Only the parent directory is listed, never the whole archive.
        parent = self._norm_rel(os.path.dirname(expected))
        return [
            item for item in self.list_files(parent, recursive=False)
            if self._norm_rel(item.remote_path) == expected
        ]

    def _delete_known_matches(self, remote_directory: str, relative_path: str, count: int) -> None:
        """Delete a known number of duplicate MEGA nodes without rescanning the remote."""
        if count <= 0:
            return
        target = self._remote_join(remote_directory, self._norm_rel(relative_path))
        for _ in range(count):
            proc = self._run(["deletefile", target])
            if proc.returncode != 0:
                raise RuntimeError(
                    proc.stderr.strip() or proc.stdout.strip() or
                    f"Failed deleting MEGA {target}"
                )

    def _cleanup_staging(self, remote_directory: str) -> None:
        """Ensure staging exists without deleting files left by interrupted uploads.

        A staged object may be the only verified remote copy if a previous run
        deleted the old final-path object and then failed during ``moveto``.
        Deleting staging contents at the beginning of the next run would turn
        that recoverable interruption into permanent data loss.  Therefore
        this method intentionally preserves all staged files and only reports
        pending leftovers for operator review.
        """
        staging_directory = f"{self._norm_rel(remote_directory)}/{self.STAGING_DIR}".strip("/")
        self._run(["mkdir", self._remote_prefix(staging_directory)], check=True)
        self._remove_empty_staging_dirs(remote_directory)
        pending = self.list_files(staging_directory)
        if pending:
            print(
                f"WARNING: MEGA staging contains {len(pending)} pending file(s). "
                "They are being preserved because they may be the only verified "
                "copy from an interrupted replacement. Inspect and verify final "
                "remote files before manually removing anything from "
                f"{self._remote_prefix(staging_directory)}."
            )

    BATCH_STAGING_SUFFIX = ".staging"

    def _batch_staging_root(self, root: str) -> str:
        return f"{root}{self.BATCH_STAGING_SUFFIX}"

    def _remove_empty_staging_dirs(self, remote_directory: str) -> None:
        """Remove empty per-upload folders under the staging directory (best effort).

        rmdirs only removes folders that are empty, so a staged file that is the only
        verified copy of an item is never touched.
        """
        root = self._norm_rel(remote_directory)
        targets = [f"{root}/{self.STAGING_DIR}".strip("/")]
        if root:
            targets.append(self._batch_staging_root(root))
        for staging_directory in targets:
            try:
                proc = self._run(["rmdirs", self._remote_prefix(staging_directory), "--leave-root"], timeout=LIST_TIMEOUT)
                if proc.returncode != 0 and not is_missing_error(proc.stderr or ""):
                    print(f"NOTE: could not remove empty MEGA staging folders: {(proc.stderr or '').strip()[:200]}")
            except RcloneTimeout:
                print("NOTE: removing empty MEGA staging folders timed out; it will be retried next run.")

    def empty_trash(self) -> bool:
        """Permanently empty the MEGA rubbish bin (counts against the quota)."""
        self.connect()
        proc = self._run(["cleanup", self._remote_prefix("")], timeout=LIST_TIMEOUT)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "MEGA cleanup failed")
        return True

    def _upload_batch(
        self,
        local_directory: str,
        remote_directory: str,
        batch: List[tuple],
    ) -> tuple[int, int, List[str]]:
        """Upload (rel, size, existing_count) items with a handful of rclone processes.

        Same safety order as the per-file path, but for the whole batch at once:
        1. copy everything to a unique staging folder (one login),
        2. check every staged file exists once with the local size,
        3. only then delete the old copies of replaced files (one process),
        4. move the staged files into place (server-side, one process) and check
           that nothing is left in staging.
        A failure at any point leaves the staged files in place for the next run.
        Returns (uploaded, bytes, errors).
        """
        root = self._norm_rel(remote_directory)
        token = uuid.uuid4().hex
        # Staging sits next to the archive folder, not inside it: rclone refuses to move
        # a folder into its own parent ("overlapping remotes").
        stage_dir = f"{self._batch_staging_root(root)}/{token}"
        stage_remote = self._remote_prefix(stage_dir)
        final_remote = self._remote_prefix(root)
        sizes = {rel: size for rel, size, _ in batch}
        replaced = [rel for rel, _, existing in batch if existing]

        with tempfile.TemporaryDirectory(prefix="reddit-stash-mega-up-") as tmp:
            all_list = os.path.join(tmp, "all.txt")
            with open(all_list, "w", encoding="utf-8", newline="\n") as fh:
                for rel in sizes:
                    fh.write(rel + "\n")

            code = self._run_streaming(
                [
                    "copy", local_directory, stage_remote,
                    "--files-from-raw", all_list,
                    "--ignore-times",
                    "--transfers", "4", "--checkers", "8",
                    "--retries", "3", "--low-level-retries", "10",
                    "--stats", "60s", "--stats-one-line", "-v",
                ],
                timeout=self.TRANSFER_TIMEOUT_BATCH,
            )

            staged: Dict[str, List[int]] = {}
            prefix = stage_dir + "/"
            for info in self.list_files(stage_dir):
                key = self._norm_rel(info.remote_path)
                key = key[len(prefix):] if key.startswith(prefix) else key
                staged.setdefault(key, []).append(info.size_bytes)

            problems = []
            for rel, size in sizes.items():
                got = staged.get(rel, [])
                if len(got) != 1 or got[0] != size:
                    problems.append(
                        f"{rel}: staged copy {'missing' if not got else f'has size {got}'} (expected {size})"
                    )
            if problems:
                head = f"MEGA batch upload incomplete (rclone exit {code}); nothing was replaced. "
                return 0, 0, [head + p for p in problems[:20]] + (
                    [f"... and {len(problems) - 20} more"] if len(problems) > 20 else []
                )

            if replaced:
                old_list = os.path.join(tmp, "old.txt")
                with open(old_list, "w", encoding="utf-8", newline="\n") as fh:
                    for rel in replaced:
                        fh.write(rel + "\n")
                proc = self._run(
                    ["delete", final_remote, "--files-from-raw", old_list],
                    timeout=self.TRANSFER_TIMEOUT_BATCH,
                )
                if proc.returncode != 0:
                    return 0, 0, [
                        "MEGA could not remove the old copies; staged files were kept: "
                        + (proc.stderr.strip() or proc.stdout.strip())[:300]
                    ]

        code = self._run_streaming(
            ["move", stage_remote, final_remote, "--delete-empty-src-dirs", "--transfers", "4"],
            timeout=self.TRANSFER_TIMEOUT_BATCH,
        )
        left = self.list_files(stage_dir)
        if code != 0 or left:
            return 0, 0, [
                f"MEGA move into place failed (rclone exit {code}); {len(left)} file(s) remain in "
                f"{stage_dir} and were kept"
            ]
        return len(sizes), sum(sizes.values()), []

    TRANSFER_TIMEOUT_BATCH = TRANSFER_TIMEOUT

    def _stage_and_replace(
        self,
        local_path: str,
        remote_directory: str,
        relative_path: str,
        existing_count: int | None = None,
    ) -> int:
        """Upload to a unique staging path, then replace all final-path nodes."""
        rel = self._norm_rel(relative_path)
        root = self._norm_rel(remote_directory)
        token = uuid.uuid4().hex
        stage_rel = f"{self.STAGING_DIR}/{token}/{rel}"
        stage_target = self._remote_join(root, stage_rel)
        final_target = self._remote_join(root, rel)
        size = os.path.getsize(local_path)

        proc = self._run(["copyto", local_path, stage_target, "--progress"], timeout=TRANSFER_TIMEOUT)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"MEGA staging upload failed: {rel}")

        # rclone verifies the completed transfer before returning success.  The staged
        # copy is therefore safe to use as the replacement before old nodes are removed.
        if existing_count is None:
            existing_count = len(self._remote_matches(root, rel))

        # Delete all old copies only after the new copy exists remotely.
        self._delete_known_matches(root, rel, existing_count)

        proc = self._run(["moveto", stage_target, final_target, "--progress"])
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"MEGA final move failed: {rel}")

        # Do not rescan the whole remote after every transfer.  moveto success means the
        # staged object was moved to the requested destination; the next directory listing
        # will verify uniqueness and size when the provider runs again.
        return size

    def upload_file(self, local_path: str, remote_path: str) -> StorageFileInfo:
        self.connect()
        normalized = self._norm_rel(remote_path)
        remote_root = self._norm_rel(os.path.dirname(normalized))
        relative = os.path.basename(normalized)
        existing_count = len(self._remote_matches(remote_root, relative))
        size = self._stage_and_replace(local_path, remote_root, relative, existing_count=existing_count)
        return StorageFileInfo(remote_path=normalized, size_bytes=size)

    def download_file(self, remote_path: str, local_path: str) -> StorageFileInfo:
        self.connect()
        source = self._remote_join("", self._norm_rel(remote_path))
        os.makedirs(os.path.dirname(local_path) or ".", exist_ok=True)
        proc = self._run(["copyto", source, local_path, "--progress"], timeout=TRANSFER_TIMEOUT)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "MEGA download failed")
        size = os.path.getsize(local_path)
        return StorageFileInfo(remote_path=self._norm_rel(remote_path), size_bytes=size)

    def delete_file(self, remote_path: str) -> bool:
        """Delete one remote file. Returns False if it was already gone."""
        self.connect()
        target = self._remote_join("", self._norm_rel(remote_path))
        proc = self._run(["deletefile", target])
        if proc.returncode == 0:
            return True
        message = proc.stderr.strip() or proc.stdout.strip() or f"Failed deleting MEGA {target}"
        if is_missing_error(message):
            return False
        raise RuntimeError(message)

    def get_file_info(self, remote_path: str) -> Optional[StorageFileInfo]:
        normalized = self._norm_rel(remote_path)
        parent = os.path.dirname(normalized)
        basename = os.path.basename(normalized)
        for item in self.list_files(parent, recursive=False):
            if self._norm_rel(item.remote_path) == normalized:
                return item
        return None

    def file_exists(self, remote_path: str) -> bool:
        return self.get_file_info(remote_path) is not None

    # ------------------------------------------------------------------
    # LOG-mode helpers
    # ------------------------------------------------------------------
    def _read_bool_from_settings(self, section: str, key: str, fallback: bool = False) -> bool:
        parser = configparser.ConfigParser()
        parser.read(get_settings_file_path())
        if parser.has_option(section, key):
            try:
                return parser.getboolean(section, key)
            except Exception:
                pass
        return fallback

    def _process_gdpr_enabled(self) -> bool:
        return self._read_bool_from_settings("Settings", "process_gdpr", fallback=False)

    def _download_log_only(self, remote_directory: str, local_directory: str, start: float) -> SyncResult:
        os.makedirs(local_directory, exist_ok=True)
        local_file = os.path.join(local_directory, self.CANONICAL_LOG_NAME)
        for candidate in (self.CANONICAL_LOG_NAME, self.LEGACY_LOG_NAME):
            matches = self._remote_matches(remote_directory, candidate)
            if len(matches) > 1:
                return SyncResult(
                    failed=1,
                    elapsed_seconds=time.time() - start,
                    errors=[
                        f"MEGA contains {len(matches)} copies of {candidate} at "
                        f"{self._remote_join(remote_directory, candidate)}; clean duplicates before continuing."
                    ],
                )
            source = self._remote_join(remote_directory, candidate)
            proc = self._run(["copyto", source, local_file, "--progress"])
            if proc.returncode == 0:
                size = os.path.getsize(local_file)
                return SyncResult(downloaded=1, bytes_transferred=size, elapsed_seconds=time.time() - start)
            if is_missing_error(proc.stderr or proc.stdout or ""):
                continue
            return SyncResult(
                failed=1,
                elapsed_seconds=time.time() - start,
                errors=[proc.stderr.strip() or proc.stdout.strip() or "MEGA log download failed"],
            )
        # No log found. That is only a fresh start if the archive itself is empty;
        # otherwise starting fresh would re-scrape everything and then replace the
        # remote log with a near-empty one.
        top_level = self._lsjson_entries(remote_directory, recursive=False)
        ignorable = {self.MANIFEST_NAME, self.STAGING_DIR, self.CANONICAL_LOG_NAME, self.LEGACY_LOG_NAME}
        existing = [
            str(e.get("Name") or e.get("Path") or "") for e in top_level
            if isinstance(e, dict) and str(e.get("Name") or e.get("Path") or "") not in ignorable
        ]
        if existing:
            return SyncResult(
                failed=1,
                elapsed_seconds=time.time() - start,
                errors=[
                    f"MEGA archive at {self._remote_prefix(remote_directory)} has content "
                    f"({', '.join(sorted(existing)[:5])}...) but no file_log.json. Refusing to start "
                    "fresh because the next upload would replace the remote log. Restore the log "
                    "or rebuild it explicitly (rebuild_file_log.py) before running again."
                ],
            )
        print("MEGA archive is empty — starting fresh.")
        return SyncResult(elapsed_seconds=time.time() - start)

    def _download_gdpr_data(self, remote_directory: str, local_directory: str) -> SyncResult:
        start = time.time()
        remote = f"{self._norm_rel(remote_directory)}/gdpr_data".strip("/")
        parent_entries = self.list_files(remote_directory)
        remote_prefix = self._norm_rel(remote)
        if not any(
            self._norm_rel(item.remote_path).startswith(remote_prefix + "/")
            for item in parent_entries
        ):
            return SyncResult(elapsed_seconds=time.time() - start)
        local = os.path.join(local_directory, "gdpr_data")
        os.makedirs(local, exist_ok=True)
        proc = self._run([
            "copy", self._remote_prefix(remote), local,
            "--transfers", "2", "--checkers", "4",
            "--low-level-retries", "20", "--retries", "10", "--progress",
        ])
        if proc.returncode != 0:
            return SyncResult(
                failed=1,
                elapsed_seconds=time.time() - start,
                errors=[proc.stderr.strip() or proc.stdout.strip() or "MEGA GDPR download failed"],
            )
        return SyncResult(downloaded=1, elapsed_seconds=time.time() - start)

    # ------------------------------------------------------------------
    # Directory upload / download
    # ------------------------------------------------------------------
    def _collect_local_files(self, local_directory: str) -> List[Path]:
        root = Path(local_directory)
        files = []
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            rel = self._norm_rel(str(path.relative_to(root)))
            if rel in {self.CANONICAL_LOG_NAME, self.LEGACY_LOG_NAME, self.MANIFEST_NAME}:
                continue
            if rel.startswith(self.STAGING_DIR + "/") or path.name.startswith("."):
                continue
            files.append(path)
        return sorted(files, key=lambda p: self._norm_rel(str(p.relative_to(root))))

    def _result(self, start: float, **kwargs) -> SyncResult:
        return SyncResult(elapsed_seconds=time.time() - start, **kwargs)

    def upload_directory(self, local_directory: str, remote_directory: str, check_type: str = "DIR") -> SyncResult:
        self.connect()
        start = time.time()
        errors: List[str] = []
        uploaded = skipped = failed = 0
        bytes_transferred = 0

        try:
            remote_prefix = self._norm_rel(remote_directory)
            self._cleanup_staging(remote_directory)
            manifest = self._load_remote_manifest(remote_directory)
            remote_entries = self.list_files(remote_directory)
            remote_by_path: Dict[str, List[StorageFileInfo]] = {}
            for info in remote_entries:
                remote_by_path.setdefault(self._norm_rel(info.remote_path), []).append(info)

            files = self._collect_local_files(local_directory)
            pending = []   # (rel, size, existing_count) that need uploading
            for path in files:
                rel = self._norm_rel(str(path.relative_to(local_directory)))
                remote_rel = f"{remote_prefix}/{rel}" if remote_prefix else rel
                digest = compute_file_hash(str(path))
                size = path.stat().st_size
                recorded = manifest.get(rel)
                existing = remote_by_path.get(remote_rel, [])

                if (
                    isinstance(recorded, dict)
                    and recorded.get("hash") == digest
                    and int(recorded.get("size") or -1) == size
                    and len(existing) == 1
                    and existing[0].size_bytes == size
                ):
                    skipped += 1
                    continue
                pending.append((rel, size, len(existing)))

            # Duplicated remote nodes need the careful per-file cleanup; everything else
            # (new files and one-for-one replacements) goes through batched uploads.
            can_batch = bool(remote_prefix)  # staging is a sibling folder, so a root is required
            duplicated = [p for p in pending if p[2] > 1 or not can_batch]
            batchable = [p for p in pending if p[2] <= 1 and can_batch]
            print(
                f"MEGA upload: {len(pending)} changed file(s) of {len(files)} "
                f"({skipped} unchanged, {len(duplicated)} with duplicate remote copies)",
                flush=True,
            )

            batches: List[List[tuple]] = []
            current: List[tuple] = []
            current_bytes = 0
            for item in batchable:
                if current and (len(current) >= self.UPLOAD_BATCH_FILES or current_bytes + item[1] > self.UPLOAD_BATCH_BYTES):
                    batches.append(current)
                    current, current_bytes = [], 0
                current.append(item)
                current_bytes += item[1]
            if current:
                batches.append(current)

            for index, batch in enumerate(batches, 1):
                print(f"MEGA upload: batch {index}/{len(batches)} ({len(batch)} file(s))", flush=True)
                done, sent, batch_errors = self._upload_batch(local_directory, remote_directory, batch)
                if batch_errors:
                    failed += len(batch)
                    errors.extend(batch_errors)
                    break
                uploaded += done
                bytes_transferred += sent
                for rel, size, _ in batch:
                    remote_rel = f"{remote_prefix}/{rel}" if remote_prefix else rel
                    remote_by_path[remote_rel] = [StorageFileInfo(remote_path=remote_rel, size_bytes=size)]

            if not errors:
                for rel, size, existing_count in duplicated:
                    remote_rel = f"{remote_prefix}/{rel}" if remote_prefix else rel
                    try:
                        transferred = self._stage_and_replace(
                            str(Path(local_directory) / rel), remote_directory, rel, existing_count=existing_count
                        )
                        uploaded += 1
                        bytes_transferred += transferred
                        remote_by_path[remote_rel] = [StorageFileInfo(remote_path=remote_rel, size_bytes=size)]
                    except Exception as exc:
                        failed += 1
                        errors.append(f"{rel}: {exc}")
                        break

            if not errors:
                existing_rels = set()
                for remote_key in remote_by_path:
                    key = remote_key[len(remote_prefix) + 1:] if remote_prefix and remote_key.startswith(remote_prefix + "/") else remote_key
                    existing_rels.add(key)
                manifest_path = self._write_manifest(local_directory, base=manifest, existing_rels=existing_rels)
                try:
                    manifest_existing = len(remote_by_path.get(
                        f"{remote_prefix}/{self.MANIFEST_NAME}" if remote_prefix else self.MANIFEST_NAME, []
                    ))
                    transferred = self._stage_and_replace(
                        manifest_path, remote_directory, self.MANIFEST_NAME, existing_count=manifest_existing
                    )
                    uploaded += 1
                    bytes_transferred += transferred
                finally:
                    try:
                        os.unlink(manifest_path)
                    except OSError:
                        pass

                local_log = os.path.join(local_directory, self.CANONICAL_LOG_NAME)
                if os.path.exists(local_log):
                    log_existing = len(remote_by_path.get(
                        f"{remote_prefix}/{self.CANONICAL_LOG_NAME}" if remote_prefix else self.CANONICAL_LOG_NAME, []
                    ))
                    transferred = self._stage_and_replace(
                        local_log, remote_directory, self.CANONICAL_LOG_NAME, existing_count=log_existing
                    )
                    uploaded += 1
                    bytes_transferred += transferred

                legacy_existing = len(
                    remote_by_path.get(
                        f"{remote_prefix}/{self.LEGACY_LOG_NAME}"
                        if remote_prefix
                        else self.LEGACY_LOG_NAME,
                        [],
                    )
                )

                self._delete_known_matches(remote_directory, self.LEGACY_LOG_NAME, legacy_existing)
                # Do not recursively remove the staging directory here. It may
                # contain files left by a previously interrupted replacement;
                # those can be the only verified remote copy of an archive item.
                # Successfully moved current uploads no longer have staged files.

        except Exception as exc:
            failed += 1
            errors.append(str(exc))

        self._remove_empty_staging_dirs(remote_directory)

        result = self._result(
            start,
            uploaded=uploaded,
            skipped=skipped,
            failed=failed,
            bytes_transferred=bytes_transferred,
            errors=errors,
        )
        print(f"MEGA upload: {result.summary()}")
        return result

    def _restore_files(
        self,
        remote_directory: str,
        local_directory: str,
        items: List[tuple[str, str, int]],
    ) -> tuple[int, int, int, List[str]]:
        """Restore (relative_path, local_path, expected_size) items in batches.

        One rclone process (one MEGA login) handles up to RESTORE_BATCH_SIZE
        files. Success is judged per file from what is on disk (exists and has
        the size MEGA listed), not from rclone's exit code alone.
        Returns (downloaded, failed, bytes_transferred, errors).
        """
        downloaded = failed = bytes_transferred = 0
        errors: List[str] = []
        total = len(items)
        if not total:
            return downloaded, failed, bytes_transferred, errors

        source = self._remote_prefix(remote_directory)
        batch_size = max(1, int(self.RESTORE_BATCH_SIZE))
        batch_count = (total + batch_size - 1) // batch_size

        for batch_index in range(batch_count):
            batch = items[batch_index * batch_size:(batch_index + 1) * batch_size]
            print(
                f"MEGA download: batch {batch_index + 1}/{batch_count} "
                f"({len(batch)} file(s); {downloaded} of {total} restored so far)",
                flush=True,
            )
            timed_out = False
            with tempfile.TemporaryDirectory(prefix="reddit-stash-mega-files-") as tmp:
                list_path = os.path.join(tmp, "files.txt")
                with open(list_path, "w", encoding="utf-8", newline="\n") as fh:
                    for rel, _, _ in batch:
                        fh.write(rel + "\n")
                try:
                    code = self._run_streaming(
                        [
                            "copy", source, local_directory,
                            # Raw list: no '#'/';' comment handling or whitespace stripping.
                            "--files-from-raw", list_path,
                            # We already decided these need restoring; MEGA has no
                            # usable mod-time/hash, so do not let rclone skip by size.
                            "--ignore-times",
                            "--transfers", "4", "--checkers", "8",
                            "-v", "--stats", "30s", "--stats-one-line",
                        ],
                        timeout=TRANSFER_TIMEOUT,
                    )
                    if code != 0:
                        errors.append(f"rclone copy exited with code {code} (batch {batch_index + 1}/{batch_count})")
                except RcloneTimeout as exc:
                    timed_out = True
                    errors.append(f"{exc} (batch {batch_index + 1}/{batch_count})")

            for rel, local_path, expected_size in batch:
                try:
                    actual = os.path.getsize(local_path) if os.path.isfile(local_path) else None
                except OSError:
                    actual = None
                if actual is not None and (expected_size <= 0 or actual == expected_size):
                    downloaded += 1
                    bytes_transferred += actual
                else:
                    failed += 1
                    if len(errors) < 50:
                        detail = "missing" if actual is None else f"size {actual} != expected {expected_size}"
                        errors.append(f"{rel}: not restored ({detail})")

            if timed_out:
                remaining = sum(len(items[i * batch_size:(i + 1) * batch_size]) for i in range(batch_index + 1, batch_count))
                if remaining:
                    failed += remaining
                    errors.append(
                        f"Aborted after timeout; {remaining} file(s) in later batches were not attempted."
                    )
                break

        return downloaded, failed, bytes_transferred, errors

    def download_directory(self, remote_directory: str, local_directory: str, check_type: str = "DIR") -> SyncResult:
        self.connect()
        start = time.time()
        os.makedirs(local_directory, exist_ok=True)
        if check_type.upper() == "LOG":
            log_result = self._download_log_only(remote_directory, local_directory, start)
            if self._process_gdpr_enabled():
                return self._merge_results(log_result, self._download_gdpr_data(remote_directory, local_directory))
            return log_result

        errors: List[str] = []
        downloaded = skipped = failed = 0
        bytes_transferred = 0
        prefix = self._norm_rel(remote_directory)
        to_restore: List[tuple[str, str, int]] = []

        try:
            manifest = self._load_remote_manifest(remote_directory)
            remote_entries = self.list_files(remote_directory)
            duplicate_paths = {}
            for info in remote_entries:
                key = self._norm_rel(info.remote_path)
                duplicate_paths[key] = duplicate_paths.get(key, 0) + 1
            duplicate_errors = [
                f"MEGA contains {count} copies of {path}; refusing ambiguous restore."
                for path, count in duplicate_paths.items() if count > 1
            ]
            if duplicate_errors:
                errors.extend(duplicate_errors[:20])
                failed += len(duplicate_errors)
            markdown_only = check_type.upper() == "MARKDOWN"
            for info in sorted(remote_entries, key=lambda i: self._norm_rel(i.remote_path)):
                if duplicate_paths.get(self._norm_rel(info.remote_path), 0) > 1:
                    continue
                if markdown_only and not info.remote_path.lower().endswith(".md"):
                    continue
                rel = self._norm_rel(info.remote_path)
                if prefix and rel.startswith(prefix + "/"):
                    rel = rel[len(prefix) + 1:]
                if rel in {self.CANONICAL_LOG_NAME, self.LEGACY_LOG_NAME, self.MANIFEST_NAME} or rel.startswith(self.STAGING_DIR + "/"):
                    continue
                local_path = os.path.join(local_directory, rel)
                recorded = manifest.get(rel)
                if os.path.exists(local_path) and isinstance(recorded, dict):
                    try:
                        if (
                            recorded.get("hash") == compute_file_hash(local_path)
                            and int(recorded.get("size") or -1) == os.path.getsize(local_path)
                        ):
                            skipped += 1
                            continue
                    except OSError:
                        pass
                to_restore.append((rel, local_path, int(info.size_bytes or 0)))

            print(
                f"MEGA download: {len(remote_entries)} remote file(s), "
                f"{skipped} already up to date, {len(to_restore)} to restore.",
                flush=True,
            )
            dl, fl, nbytes, restore_errors = self._restore_files(
                remote_directory, local_directory, to_restore
            )
            downloaded += dl
            failed += fl
            bytes_transferred += nbytes
            errors.extend(restore_errors)

            # Commit local log last, so a failed restore never makes the local archive look complete.
            if not errors:
                log_result = self._download_log_only(remote_directory, local_directory, time.time())
                downloaded += log_result.downloaded
                failed += log_result.failed
                bytes_transferred += log_result.bytes_transferred
                errors.extend(log_result.errors)

        except Exception as exc:
            failed += 1
            errors.append(str(exc))

        result = self._result(
            start,
            downloaded=downloaded,
            skipped=skipped,
            failed=failed,
            bytes_transferred=bytes_transferred,
            errors=errors,
        )
        print(f"MEGA download: {result.summary()}")
        return result

    def _merge_results(self, a: SyncResult, b: SyncResult) -> SyncResult:
        return SyncResult(
            uploaded=a.uploaded + b.uploaded,
            downloaded=a.downloaded + b.downloaded,
            skipped=a.skipped + b.skipped,
            failed=a.failed + b.failed,
            bytes_transferred=a.bytes_transferred + b.bytes_transferred,
            elapsed_seconds=max(a.elapsed_seconds, b.elapsed_seconds),
            errors=[*a.errors, *b.errors],
        )

    def __repr__(self) -> str:
        return f"MegaStorageProvider(remote={self._mega_remote!r})"


__all__ = ["MegaStorageProvider"]
                 
