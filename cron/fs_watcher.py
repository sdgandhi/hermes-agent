"""Filesystem event watcher for cron jobs.

The watcher is gateway-owned and optional. If ``watchdog`` is unavailable,
time-based cron keeps working and filesystem-triggered jobs remain dormant
with a clear warning in the logs.
"""

from __future__ import annotations

import fnmatch
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from cron.jobs import JOBS_FILE, load_jobs
from cron.scheduler import dispatch_filesystem_jobs

logger = logging.getLogger(__name__)

try:
    from watchdog.events import FileSystemEventHandler
    from watchdog.observers import Observer

    HAS_WATCHDOG = True
except ImportError:  # pragma: no cover - exercised through HAS_WATCHDOG checks
    FileSystemEventHandler = object  # type: ignore[assignment,misc]
    Observer = None  # type: ignore[assignment]
    HAS_WATCHDOG = False


_WATCHDOG_EVENT_MAP = {
    "created": "create",
    "modified": "modify",
    "deleted": "delete",
    "moved": "move",
}


def _event_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def _matches_any(path: str, patterns: List[str]) -> bool:
    if not patterns:
        return True
    basename = Path(path).name
    return any(fnmatch.fnmatch(path, pattern) or fnmatch.fnmatch(basename, pattern) for pattern in patterns)


def filesystem_event_matches_job(job: Dict[str, Any], event: Dict[str, Any]) -> bool:
    """Return True when a normalized filesystem event should trigger *job*."""
    trigger = job.get("trigger") or {}
    if trigger.get("kind") != "filesystem":
        return False

    event_type = event.get("event_type")
    if event_type not in (trigger.get("events") or []):
        return False

    paths = [str(p) for p in trigger.get("paths") or []]
    event_path = str(event.get("path") or "")
    if not event_path:
        return False

    recursive = bool(trigger.get("recursive", True))
    matched_root = None
    event_path_obj = Path(event_path).expanduser().resolve(strict=False)
    for root in paths:
        root_path = Path(root)
        try:
            if root_path == event_path_obj or root_path in event_path_obj.parents:
                if recursive or root_path == event_path_obj.parent or root_path == event_path_obj:
                    matched_root = root_path
                    break
        except RuntimeError:
            continue
    if matched_root is None:
        return False

    try:
        relative = str(event_path_obj.relative_to(matched_root))
    except ValueError:
        relative = event_path

    ignore_patterns = trigger.get("ignore_patterns") or []
    if ignore_patterns and (_matches_any(relative, ignore_patterns) or _matches_any(event_path, ignore_patterns)):
        return False

    patterns = trigger.get("patterns") or ["*"]
    return _matches_any(relative, patterns) or _matches_any(event_path, patterns)


class _CronFilesystemEventHandler(FileSystemEventHandler):  # type: ignore[misc,valid-type]
    def __init__(self, watcher: "FilesystemCronWatcher") -> None:
        self._watcher = watcher

    def on_any_event(self, event) -> None:  # pragma: no cover - thin watchdog adapter
        event_type = _WATCHDOG_EVENT_MAP.get(getattr(event, "event_type", ""))
        if not event_type:
            return
        payload = {
            "event_type": event_type,
            "path": str(getattr(event, "src_path", "") or ""),
            "timestamp": _event_timestamp(),
            "is_directory": bool(getattr(event, "is_directory", False)),
        }
        if event_type == "move":
            payload["old_path"] = payload["path"]
            payload["path"] = str(getattr(event, "dest_path", "") or payload["path"])
        self._watcher.handle_event(payload)


class FilesystemCronWatcher:
    """Watch filesystem-triggered cron jobs and dispatch debounced events."""

    def __init__(
        self,
        *,
        adapters=None,
        loop=None,
        refresh_interval_seconds: float = 30.0,
    ) -> None:
        self.adapters = adapters
        self.loop = loop
        self.refresh_interval_seconds = refresh_interval_seconds
        self._observer = None
        self._handler = None
        self._stop_event = threading.Event()
        self._reload_lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}
        self._pending_events: Dict[str, List[Dict[str, Any]]] = {}
        self._timers: Dict[str, threading.Timer] = {}
        self._refresh_thread: Optional[threading.Thread] = None
        self._jobs_mtime: Optional[float] = None

    def start(self) -> bool:
        if not HAS_WATCHDOG:
            logger.warning(
                "Filesystem cron triggers disabled: install watchdog to enable file watching."
            )
            return False
        self.reload()
        self._refresh_thread = threading.Thread(
            target=self._refresh_loop,
            name="cron-fs-watch-refresh",
            daemon=True,
        )
        self._refresh_thread.start()
        return True

    def stop(self) -> None:
        self._stop_event.set()
        for timer in list(self._timers.values()):
            timer.cancel()
        self._timers.clear()
        if self._observer is not None:
            self._observer.stop()
            self._observer.join(timeout=5)
            self._observer = None
        if self._refresh_thread is not None:
            self._refresh_thread.join(timeout=5)
            self._refresh_thread = None

    def reload(self) -> None:
        if not HAS_WATCHDOG:
            return
        with self._reload_lock:
            jobs = {
                job["id"]: job
                for job in load_jobs()
                if job.get("enabled", True)
                and (job.get("trigger") or {}).get("kind") == "filesystem"
            }
            self._jobs = jobs
            self._restart_observer(jobs)
            try:
                self._jobs_mtime = JOBS_FILE.stat().st_mtime
            except OSError:
                self._jobs_mtime = None

    def handle_event(self, event: Dict[str, Any]) -> None:
        matched: list[tuple[str, Dict[str, Any]]] = []
        with self._reload_lock:
            for job_id, job in self._jobs.items():
                if filesystem_event_matches_job(job, event):
                    matched.append((job_id, job))

        for job_id, job in matched:
            self._queue_event(job_id, job, dict(event))

    def _queue_event(self, job_id: str, job: Dict[str, Any], event: Dict[str, Any]) -> None:
        debounce = float((job.get("trigger") or {}).get("debounce_seconds") or 2.0)
        with self._reload_lock:
            self._pending_events.setdefault(job_id, []).append(event)
            existing = self._timers.pop(job_id, None)
            if existing is not None:
                existing.cancel()
            timer = threading.Timer(debounce, self._flush_job, args=(job_id,))
            timer.daemon = True
            self._timers[job_id] = timer
            timer.start()

    def _flush_job(self, job_id: str) -> None:
        with self._reload_lock:
            events = self._pending_events.pop(job_id, [])
            self._timers.pop(job_id, None)
        if not events:
            return
        logger.info("Filesystem cron trigger firing job %s with %d event(s)", job_id, len(events))
        dispatch_filesystem_jobs(
            {job_id: events},
            adapters=self.adapters,
            loop=self.loop,
            sync=False,
            verbose=False,
        )

    def _restart_observer(self, jobs: Dict[str, Dict[str, Any]]) -> None:
        if self._observer is not None:
            self._observer.stop()
            self._observer.join(timeout=5)

        observer = Observer()
        handler = _CronFilesystemEventHandler(self)
        scheduled: set[tuple[str, bool]] = set()
        for job in jobs.values():
            trigger = job.get("trigger") or {}
            recursive = bool(trigger.get("recursive", True))
            for raw_path in trigger.get("paths") or []:
                watch_path = Path(raw_path)
                if watch_path.is_file():
                    watch_path = watch_path.parent
                if not watch_path.exists():
                    logger.warning(
                        "Filesystem cron job '%s' watch path does not exist yet: %s",
                        job.get("name", job.get("id")),
                        watch_path,
                    )
                    continue
                key = (str(watch_path), recursive)
                if key in scheduled:
                    continue
                observer.schedule(handler, str(watch_path), recursive=recursive)
                scheduled.add(key)

        if scheduled:
            observer.start()
            logger.info("Filesystem cron watcher started for %d path(s)", len(scheduled))
        else:
            logger.info("Filesystem cron watcher has no existing paths to watch")

        self._observer = observer
        self._handler = handler

    def _refresh_loop(self) -> None:
        while not self._stop_event.wait(self.refresh_interval_seconds):
            try:
                mtime = JOBS_FILE.stat().st_mtime
            except OSError:
                mtime = None
            if mtime != self._jobs_mtime:
                try:
                    self.reload()
                except Exception as exc:
                    logger.warning("Filesystem cron watcher reload failed: %s", exc)
