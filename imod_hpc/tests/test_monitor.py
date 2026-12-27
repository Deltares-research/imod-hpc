"""Following jobs: details, status, progress while waiting, the log as it grows."""

import subprocess
import sys
from pathlib import Path

import pytest

import imod_hpc
from imod_hpc import cli, exchange, jobs, records
from imod_hpc import watch as watch_module
from imod_hpc.tests.fakes import FakeCluster, write_simulation

MFSIM = "begin timing\n  tdis6 sim.tdis\nend timing\nbegin models\n  gwf6 gwf.nam flow\nend models\n"
TDIS = "begin perioddata\n  365.0 1 1.0\n  365.0 4 1.0\n  365.0 5 1.2\nend perioddata\n"
SOLVING = "    Solving:  Stress period:     {}    Time step:     {}\n"


def _simulation(folder: Path) -> Path:
    write_simulation(folder, MFSIM)
    (folder / "sim.tdis").write_text(TDIS)  # 10 time steps
    return folder


class SequenceCluster(FakeCluster):
    """Gives the states of ``sequence`` one by one, then the last one."""

    def __init__(self, sequence: list[str], on_state=None) -> None:
        super().__init__()
        self.sequence = sequence
        self.on_state = on_state

    def state(self, job_id: str) -> str:
        state = self.sequence.pop(0) if len(self.sequence) > 1 else self.sequence[0]
        if self.on_state:
            self.on_state(state)
        return state


def test_details(shared):
    cluster = FakeCluster()
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    cluster.states[job.id] = "RUNNING"
    details = cluster.details(job.id)
    assert details["state"] == "RUNNING"
    assert details["workdir"] == "/share/run"
    assert details["reason"] == "" and details["start"] == ""
    cluster.states[job.id] = "COMPLETED"
    assert cluster.details(job.id)["elapsed"] == "1:00:00"  # from sacct
    assert cluster.details("999") == {}


def test_from_id(shared):
    cluster = FakeCluster()
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    found = jobs.Job.from_id(job.id, cluster)
    assert found.local_dir == job.local_dir
    assert str(found.remote_dir) == "/share/run"
    assert found.name == job.name
    assert found.log_name == job.log_name
    assert found.script == job.script
    with pytest.raises(ValueError, match="does not know job"):
        jobs.Job.from_id("999", cluster)


def test_status_running(shared):
    cluster = FakeCluster()
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    cluster.states[job.id] = "RUNNING"
    job.log_path.write_text("start\n" + SOLVING.format(1, 1) + SOLVING.format(2, 4))
    text = job.status()
    assert f"Job {job.id} ({job.name}): RUNNING on 4vcpu, 1 node, 2 cores" in text
    assert "time:     30:00 of 1:00:00 (50%)" in text
    # 4 of 10 steps in 30 minutes: 45 minutes to go, beyond the limit of 1 hour
    assert "progress: 40% (4 of 10 time steps), about 0:45 to go: MORE than" in text
    assert "Last lines of the log:\nstart\n" in text
    # 6 of 10 steps in 30 minutes: 20 minutes to go, in time
    job.log_path.write_text(SOLVING.format(3, 2))
    text = job.status()
    assert "progress: 60% (6 of 10 time steps), about 0:20 to go\n" in text


def test_status_pending(shared):
    cluster = FakeCluster()
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    cluster.states[job.id] = "PENDING"
    cluster.reasons[job.id] = "Priority"
    text = job.status()
    assert "waiting:  Priority, expected start 2026-12-18T15:00:00" in text
    assert "progress" not in text


def test_progress_reads_the_end_of_a_long_log(shared, monkeypatch):
    monkeypatch.setattr(exchange, "_TAIL_BYTES", 100)
    folder = _simulation(shared / "run")
    job = imod_hpc.submit(folder, cluster=FakeCluster())
    job.log_path.write_text(SOLVING.format(2, 4) + "x" * 500 + "\n")
    assert job.progress() == pytest.approx(0.4)  # not in the tail: whole file
    job.log_path.write_text("x" * 500 + "\n" + SOLVING.format(3, 1))
    assert job.progress() == pytest.approx(0.5)


def test_wait_prints_progress(shared, capsys):
    folder = _simulation(shared / "run")
    cluster = SequenceCluster(["RUNNING", "RUNNING", "RUNNING", "COMPLETED"])
    job = imod_hpc.submit(folder, cluster=cluster)
    steps = iter([(1, 1), (2, 1), (2, 1), (3, 5)])

    def write_log(state):
        if state == "RUNNING":
            with open(job.log_path, "a") as f:
                f.write(SOLVING.format(*next(steps)))

    cluster.on_state = write_log
    job.wait()
    out = capsys.readouterr().out
    assert out.count("RUNNING") == 1
    assert "10% (1 of 10 time steps)" in out
    assert "0%" not in out.replace("10%", "")  # no progress line before a step is done
    assert out.count("10%") == 1  # printed once per percent
    assert "COMPLETED" in out


def test_wait_follow_prints_the_log(shared, capsys):
    folder = write_simulation(shared / "run")
    cluster = SequenceCluster(["PENDING", "RUNNING", "RUNNING", "COMPLETED"])
    job = imod_hpc.submit(folder, cluster=cluster)
    lines = iter(["building\n", "half", " a line\n", "done\n"])

    def write_log(state):
        with open(job.log_path, "a") as f:
            f.write(next(lines, ""))

    cluster.on_state = write_log
    job.wait(follow=True, verbose=False)
    assert capsys.readouterr().out == "building\nhalf a line\ndone\n"


def test_follow(shared, capsys):
    folder = write_simulation(shared / "run")
    cluster = SequenceCluster(["RUNNING", "RUNNING", "COMPLETED"])
    job = imod_hpc.submit(folder, cluster=cluster)
    job.log_path.write_text("one\ntwo\nthree\n")
    lines = iter(["four\n", "five\n"])

    def write_log(state):
        with open(job.log_path, "a") as f:
            f.write(next(lines, ""))

    cluster.on_state = write_log
    job.follow(poll_seconds=0.01, lines=2)
    assert capsys.readouterr().out == "two\nthree\nfour\nfive\n"


def test_cli_status_and_log(shared, capsys, monkeypatch):
    cluster = FakeCluster()
    monkeypatch.setattr(cli, "Cluster", lambda config: cluster)
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    job.log_path.write_text("first\nsecond\n")
    assert cli.main(["status", job.id, "-n", "1"]) == 0
    out = capsys.readouterr().out
    assert "COMPLETED" in out and "second" in out and "first" not in out
    assert cli.main(["log", job.id, "-n", "0"]) == 0
    assert capsys.readouterr().out == "first\nsecond\n"
    assert cli.main(["log", job.id, "--follow"]) == 0
    assert "second" in capsys.readouterr().out
    assert cli.main(["log", "999"]) == 1
    assert cli.main(["status", "999"]) == 0
    assert "does not know job 999" in capsys.readouterr().out


def test_watch(shared, capsys, monkeypatch):
    cluster = FakeCluster()
    a = imod_hpc.submit(_simulation(shared / "a"), cluster=cluster)
    b = imod_hpc.submit(write_simulation(shared / "b"), cluster=cluster)
    cluster.states.update({a.id: "RUNNING", b.id: "PENDING"})
    cluster.reasons[b.id] = "Priority"
    a.log_path.write_text(SOLVING.format(2, 4))
    steps = iter([{a.id: "COMPLETED", b.id: "RUNNING"}, {b.id: "COMPLETED"}])
    monkeypatch.setattr(
        watch_module.time, "sleep", lambda s: cluster.states.update(next(steps))
    )
    watch_module.watch(cluster=cluster, until_done=True, clear=False, interval=1)
    screens = capsys.readouterr().out.split("imod-hpc watch  ")[1:]
    assert len(screens) == 3
    assert "Priority, expected start 2026-12-18 15:00" in screens[0]
    assert "progress 40% (4 of 10 time steps), about 0:45 to go" in screens[0]
    assert "|     Solving:  Stress period:     2" in screens[0]  # last line of the log
    assert f"{b.id} PENDING -> RUNNING" in screens[1]
    assert f"{a.id} RUNNING -> COMPLETED" in screens[1]
    assert f"{b.id} RUNNING -> COMPLETED" in screens[2]


def test_watch_given_and_unknown_jobs(shared, capsys):
    cluster = FakeCluster()
    a = imod_hpc.submit(write_simulation(shared / "a"), cluster=cluster)
    imod_hpc.submit(write_simulation(shared / "b"), cluster=cluster)
    watch_module.watch([a.id, "999"], cluster=cluster, until_done=True, clear=False)
    out = capsys.readouterr().out
    assert f"{a.id}  imodhpc_a" in out and "imodhpc_b" not in out
    assert "999  (unknown to the cluster)" in out


def test_watch_window(shared, monkeypatch):
    started = []
    monkeypatch.setattr(watch_module.os, "name", "nt")
    monkeypatch.setattr(
        watch_module.subprocess, "Popen", lambda args, **kw: started.append(args)
    )
    monkeypatch.setattr(
        watch_module.subprocess, "CREATE_NEW_CONSOLE", 16, raising=False
    )
    assert cli.main(["--profile", "hal8", "watch", "--window", "--interval", "5"]) == 0
    assert started[0][-8:] == [  # after conhost and python
        "-m",
        "imod_hpc.cli",
        "--profile",
        "hal8",
        "watch",
        "--interval",
        "5",
        "--keep-open",
    ]


def test_from_id_finds_the_log(shared, monkeypatch):
    cluster = FakeCluster()
    job = imod_hpc.submit(_simulation(shared / "run"), cluster=cluster)
    # a job submitted from another machine: no record here
    records._path(cluster.config.cluster["host"], job.id).unlink()
    # a log in .imod-hpc, as Python jobs write it
    (job.local_dir / ".imod-hpc" / f"mine-{job.id}.out").write_text("in .imod-hpc\n")
    assert jobs.Job.from_id(job.id, cluster).log() == "in .imod-hpc"
    # no log yet: Slurm's --output
    (job.local_dir / ".imod-hpc" / f"mine-{job.id}.out").unlink()
    run = cluster.run

    def stdout(command, check=True, timeout=120):
        if "StdOut" in command:
            return "/share/run/logs/%x-%j.out\n"
        return run(command, check, timeout)

    monkeypatch.setattr(cluster, "run", stdout)
    found = jobs.Job.from_id(job.id, cluster)
    assert found.log_name == f"logs/{job.name}-%j.out"


def test_watch_shows_the_error_of_a_failed_job(shared):
    cluster = FakeCluster()
    job = imod_hpc.submit(write_simulation(shared / "run"), cluster=cluster)
    cluster.states[job.id] = "FAILED"
    job.log_path.write_text("ok\nTraceback\n  boom\nRuntimeError: failed\nexited 1\n")
    text = "\n".join(watch_module.rows(job.id, cluster.details(job.id), job, lines=1))
    assert "RuntimeError: failed" in text and "| exited 1" in text


class SlowCluster(FakeCluster):
    """
    A FakeCluster whose ssh times out on the calls numbered in ``slow`` of the
    commands that contain ``match``.
    """

    def __init__(self, slow: set[int], match: str) -> None:
        super().__init__()
        self.slow = slow
        self.match = match
        self.calls = 0

    def run(self, command, check=True, timeout=120):
        if self.match in command:
            self.calls += 1
            if self.calls in self.slow:
                raise subprocess.TimeoutExpired(["ssh"], timeout)
        return super().run(command, check, timeout)


def test_watch_rides_out_a_slow_connection(shared, capsys, monkeypatch):
    cluster = SlowCluster(slow={2}, match="%i|")  # the queue, second refresh
    job = imod_hpc.submit(write_simulation(shared / "a"), cluster=cluster)
    cluster.states[job.id] = "RUNNING"
    steps = iter([{}, {job.id: "COMPLETED"}])
    monkeypatch.setattr(
        watch_module.time, "sleep", lambda s: cluster.states.update(next(steps))
    )
    watch_module.watch(cluster=cluster, until_done=True, clear=False, interval=1)
    screens = capsys.readouterr().out.split("imod-hpc watch  ")[1:]
    assert len(screens) == 3
    assert "could not reach the cluster (no answer in 120 s)" in screens[1]
    assert f"{job.id}  imodhpc_a" in screens[1]  # the jobs of the last screen
    assert "could not reach" not in screens[2]
    assert f"{job.id} RUNNING -> COMPLETED" in screens[2]


def test_watch_fails_if_the_cluster_never_answers(shared):
    cluster = SlowCluster(slow={1}, match="%i|")
    with pytest.raises(subprocess.TimeoutExpired):
        watch_module.watch(cluster=cluster, clear=False)


def test_wait_rides_out_a_slow_connection(shared, capsys, monkeypatch):
    cluster = SlowCluster(slow={1}, match="-o State")
    job = imod_hpc.submit(write_simulation(shared / "a"), cluster=cluster)
    monkeypatch.setattr(jobs.time, "sleep", lambda s: None)
    job.wait()
    assert job.ok
    assert "could not reach the cluster (no answer in 120 s)" in capsys.readouterr().out


def test_watch_clears_the_jobs_that_are_over(shared, capsys, monkeypatch):
    cluster = FakeCluster()
    a = imod_hpc.submit(write_simulation(shared / "a"), cluster=cluster)
    b = imod_hpc.submit(write_simulation(shared / "b"), cluster=cluster)
    cluster.states.update({a.id: "RUNNING", b.id: "PENDING"})
    steps = iter(
        [
            ({a.id: "FAILED", b.id: "RUNNING"}, ""),
            ({}, "c"),  # clear: a and the changes go
            ({b.id: "COMPLETED"}, ""),
        ]
    )

    def pause(seconds):
        states, key = next(steps)
        cluster.states.update(states)
        return key

    monkeypatch.setattr(watch_module, "_pause", pause)
    watch_module.watch(cluster=cluster, until_done=True, clear=False, interval=1)
    screens = capsys.readouterr().out.split("imod-hpc watch  ")[1:]
    assert len(screens) == 4
    assert f"{a.id}  imodhpc_a" in screens[1] and "Changes:" in screens[1]
    assert "imodhpc_a" not in screens[2] and "Changes:" not in screens[2]
    assert f"{b.id}  imodhpc_b" in screens[2]
    assert f"{b.id} RUNNING -> COMPLETED" in screens[3]


@pytest.mark.skipif(sys.platform != "win32", reason="Windows shortcuts")
def test_watch_shortcut(tmp_path):
    path = watch_module.make_shortcut(["--profile", "hal8", "watch"], tmp_path)
    assert path == tmp_path / "imod-hpc watch.lnk" and path.exists()
    assert watch_module._window_command([])[0].lower().endswith("conhost.exe")
    assert watch_module.ICON.exists()
