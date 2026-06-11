from datetime import datetime, timezone

from cron.jobs import (
    create_job,
    get_due_jobs,
    list_jobs,
    mark_job_run,
    parse_filesystem_trigger,
    save_jobs,
)
from cron.fs_watcher import FilesystemCronWatcher, filesystem_event_matches_job
from cron.scheduler import dispatch_filesystem_jobs


import pytest


@pytest.fixture()
def tmp_cron_dir(tmp_path, monkeypatch):
    monkeypatch.setattr("cron.jobs.CRON_DIR", tmp_path / "cron")
    monkeypatch.setattr("cron.jobs.JOBS_FILE", tmp_path / "cron" / "jobs.json")
    monkeypatch.setattr("cron.jobs.OUTPUT_DIR", tmp_path / "cron" / "output")
    monkeypatch.setattr("cron.fs_watcher.JOBS_FILE", tmp_path / "cron" / "jobs.json")
    return tmp_path


def test_parse_filesystem_trigger_normalizes_defaults(tmp_path):
    trigger = parse_filesystem_trigger(str(tmp_path))

    assert trigger["kind"] == "filesystem"
    assert trigger["paths"] == [str(tmp_path.resolve())]
    assert trigger["events"] == ["create", "modify", "delete", "move"]
    assert trigger["patterns"] == ["*"]
    assert trigger["ignore_patterns"] == []
    assert trigger["recursive"] is True
    assert trigger["debounce_seconds"] == 2.0
    assert trigger["display"].startswith("watch ")


def test_filesystem_job_storage_is_not_time_due(tmp_cron_dir):
    job = create_job(
        prompt="Run tests",
        schedule=None,
        trigger=parse_filesystem_trigger(str(tmp_cron_dir), events=["modify"]),
    )

    assert job["schedule"] is None
    assert job["next_run_at"] is None
    assert job["trigger"]["kind"] == "filesystem"
    assert list_jobs()[0]["schedule_display"].startswith("watch ")
    assert get_due_jobs() == []


def test_legacy_jobs_default_to_time_trigger(tmp_cron_dir):
    save_jobs([
        {
            "id": "abc123deadbe",
            "name": "legacy",
            "prompt": "p",
            "schedule": {"kind": "interval", "minutes": 60, "display": "every 60m"},
            "schedule_display": "every 60m",
            "enabled": True,
        }
    ])

    job = list_jobs()[0]

    assert job["trigger"] == {"kind": "time"}
    assert job["schedule_display"] == "every 60m"


def test_mark_filesystem_job_run_stays_scheduled(tmp_cron_dir):
    job = create_job(
        prompt="Run tests",
        schedule=None,
        trigger=parse_filesystem_trigger(str(tmp_cron_dir)),
    )

    mark_job_run(job["id"], True)
    updated = list_jobs()[0]

    assert updated["enabled"] is True
    assert updated["state"] == "scheduled"
    assert updated["next_run_at"] is None


def test_filesystem_event_matching_patterns_and_ignores(tmp_path):
    job = {
        "trigger": parse_filesystem_trigger(
            str(tmp_path),
            events=["modify"],
            patterns=["*.py"],
            ignore_patterns=["*_generated.py"],
        )
    }

    assert filesystem_event_matches_job(
        job,
        {"event_type": "modify", "path": str(tmp_path / "app.py")},
    )
    assert not filesystem_event_matches_job(
        job,
        {"event_type": "modify", "path": str(tmp_path / "app_generated.py")},
    )
    assert not filesystem_event_matches_job(
        job,
        {"event_type": "delete", "path": str(tmp_path / "app.py")},
    )


def test_watcher_debounces_and_dispatches(monkeypatch, tmp_path):
    calls = []
    watcher = FilesystemCronWatcher(refresh_interval_seconds=999)
    job = {
        "id": "job1",
        "enabled": True,
        "trigger": parse_filesystem_trigger(str(tmp_path), debounce_seconds=0.1),
    }
    watcher._jobs = {"job1": job}

    monkeypatch.setattr(
        "cron.fs_watcher.dispatch_filesystem_jobs",
        lambda job_events, **kwargs: calls.append(job_events) or 1,
    )

    watcher.handle_event({"event_type": "modify", "path": str(tmp_path / "a.txt")})
    watcher.handle_event({"event_type": "modify", "path": str(tmp_path / "b.txt")})

    for timer in list(watcher._timers.values()):
        timer.cancel()
    watcher._flush_job("job1")

    assert len(calls) == 1
    assert len(calls[0]["job1"]) == 2


def test_dispatch_filesystem_jobs_injects_event_context(monkeypatch, tmp_cron_dir):
    job = create_job(
        prompt="Summarize the change",
        schedule=None,
        trigger=parse_filesystem_trigger(str(tmp_cron_dir), events=["modify"]),
    )
    seen = {}

    def fake_run_job(j):
        seen["prompt"] = j["prompt"]
        return True, "output", "[SILENT]", None

    monkeypatch.setattr("cron.scheduler.run_job", fake_run_job)
    monkeypatch.setattr("cron.scheduler.save_job_output", lambda job_id, output: tmp_cron_dir / "out.md")
    monkeypatch.setattr("cron.scheduler._deliver_result", lambda *args, **kwargs: None)

    count = dispatch_filesystem_jobs(
        {
            job["id"]: [
                {
                    "event_type": "modify",
                    "path": str(tmp_cron_dir / "watched.py"),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            ]
        },
        sync=True,
    )

    assert count == 1
    assert "[Filesystem trigger event context]" in seen["prompt"]
    assert "modify:" in seen["prompt"]
    assert "Summarize the change" in seen["prompt"]
