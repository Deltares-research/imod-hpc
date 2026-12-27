"""
File exchange over ssh: sending, reading logs and progress, fetching, records.

The shell commands of the exchange run in a local bash (Git Bash on Windows), in
a folder that plays the cluster's disk; Slurm commands go to the fake cluster.
"""

import io
import os
import shutil
import subprocess
import tarfile
from pathlib import Path, PurePosixPath

import pytest

import imod_hpc
from imod_hpc import exchange, jobs, records
from imod_hpc.tests.fakes import MFSIM_SERIAL, FakeCluster, write_simulation

SLURM = ("sbatch", "squeue", "sacct", "sinfo", "scancel", "scontrol")
SOLVING = "    Solving:  Stress period:     {}    Time step:     {}\n"


def _bash() -> str | None:
    found = shutil.which("bash")
    if os.name != "nt":
        return found
    # Git Bash, not the bash of WSL (in System32), which has other paths
    if found and "system32" not in found.lower():
        return found
    git = shutil.which("git")
    for root in Path(git).parents if git else []:
        candidate = root / "usr" / "bin" / "bash.exe"
        if candidate.is_file():
            return str(candidate)
    return None


BASH = _bash()


class ShellCluster(FakeCluster):
    """A fake Slurm, with other commands run in a local bash."""

    def _command(self, command: str) -> list[str]:
        assert BASH is not None
        return [BASH, "-c", command]

    def run(self, command: str, check: bool = True, timeout: float | None = 120) -> str:
        if command.startswith(SLURM):
            return super().run(command, check, timeout)
        self.commands.append(command)
        result = subprocess.run(
            self._command(command), capture_output=True, text=True, timeout=timeout
        )
        return result.stdout

    def process(self, command: str, **kwargs):
        self.commands.append(command)
        return super().process(command, **kwargs)

    def run_bytes(self, command: str, timeout: float | None = 120):
        self.commands.append(command)
        return super().run_bytes(command, timeout)


@pytest.fixture
def project(shared: Path, tmp_path: Path) -> Path:
    """A pixi project outside the shared drive."""
    root = tmp_path / "project"
    root.mkdir()
    (root / "pixi.toml").write_bytes(b"[workspace]\n")
    return root


@pytest.fixture
def cluster(shared: Path, tmp_path: Path) -> ShellCluster:
    if BASH is None:
        pytest.skip("no bash")
    work = tmp_path / "remote" / "work"
    work.mkdir(parents=True)
    config = imod_hpc.load_config(
        paths__exchange="ssh", paths__remote_work=work.as_posix(), time="0-01:00:00"
    )
    return ShellCluster(config)


def _remote(job: jobs.Job) -> Path:
    """The job's folder on the "cluster", as a path on this machine."""
    if os.name != "nt":
        return Path(str(job.remote_dir))
    assert BASH is not None
    # Git Bash paths: /c/... or /tmp/... for the temporary folder
    found = subprocess.run(
        [BASH, "-c", f"cygpath -m '{job.remote_dir}'"], capture_output=True, text=True
    )
    return Path(found.stdout.strip())


def test_project_root(tmp_path: Path) -> None:
    root = tmp_path / "proj"
    run = root / "models" / "run1"
    run.mkdir(parents=True)
    assert exchange.project_root(run) == run.parent  # no project: the parent
    (root / "pixi.toml").write_bytes(b"")
    assert exchange.project_root(run) == root
    assert exchange.remote_relative(run) == PurePosixPath("proj/models/run1")
    assert exchange.remote_relative(root) == PurePosixPath("proj")


def test_pack_leaves_out_own_files(tmp_path: Path) -> None:
    folder = write_simulation(tmp_path / "run")
    (folder / ".imod-hpc").mkdir()
    (folder / ".imod-hpc" / "old.sh").write_bytes(b"")
    (folder / "sub" / ".pixi").mkdir(parents=True)
    (folder / "sub" / ".pixi" / "big").write_bytes(b"")
    (folder / "sub" / "data.txt").write_bytes(b"data")
    stream = io.BytesIO()
    sizes = [(folder / name).stat().st_size for name in ("mfsim.nam", "sub/data.txt")]
    assert exchange.pack(folder, stream) == sum(sizes)
    stream.seek(0)
    with tarfile.open(fileobj=stream) as tar:
        names = sorted(tar.getnames())
    assert names == ["mfsim.nam", "sub", "sub/data.txt"]


def test_kind(shared: Path) -> None:
    assert exchange.kind(FakeCluster()) == "shared"
    config = imod_hpc.load_config(paths__exchange="ssh")
    assert exchange.kind(FakeCluster(config)) == "ssh"
    local = FakeCluster(config)
    local.executor = "local"  # on the cluster itself the files are local
    assert exchange.kind(local) == "shared"
    with pytest.raises(ValueError, match="exchange"):
        exchange.kind(FakeCluster(imod_hpc.load_config(paths__exchange="ftp")))


def test_submit_over_ssh(cluster: ShellCluster, project: Path, capsys) -> None:
    folder = write_simulation(project / "models" / "run1", MFSIM_SERIAL)
    job = imod_hpc.submit(folder, cluster=cluster)
    assert job.exchange == "ssh"
    assert job.local_dir == folder.absolute()
    assert job.remote_dir.parts[-3:] == ("project", "models", "run1")
    remote = _remote(job)
    assert (remote / "mfsim.nam").is_file()
    assert (remote / ".imod-hpc" / "sent").is_file()
    assert (remote / job.script).read_text() == (folder / job.script).read_text()
    sbatch = next(c for c in cluster.commands if c.startswith("sbatch"))
    assert f"--chdir={job.remote_dir}" in sbatch
    assert "sent run1" in capsys.readouterr().out
    assert job.log_location.endswith(f":{job.remote_dir}/{job.log_file}")

    # the job runs on the "cluster": a log and a result
    (remote / job.log_file).write_bytes(("start\n" + SOLVING.format(1, 1)).encode())
    (remote / "heads.hds").write_bytes(b"heads")
    assert job.log() == "start\n" + SOLVING.format(1, 1).rstrip("\n")
    assert job.files.read(job.log_file, 6) == (
        len("start\n" + SOLVING.format(1, 1)),
        SOLVING.format(1, 1).encode(),
    )
    assert job.files.find([f"*-{job.id}.out"]) == [job.log_file]
    assert not (folder / "heads.hds").exists()

    job.wait(verbose=False)
    assert job.fetched
    assert (folder / "heads.hds").read_text() == "heads"
    assert (folder / job.log_file).is_file()
    assert not (folder / ".imod-hpc" / "sent").exists()
    assert not remote.exists()  # removed after the fetch
    assert job.log().startswith("start")  # from this machine now
    assert job.log_location == str(folder / job.log_file)


def test_record_finds_ssh_job(cluster: ShellCluster, project: Path) -> None:
    folder = write_simulation(project / "run", MFSIM_SERIAL)
    job = imod_hpc.submit(folder, cluster=cluster)
    found = jobs.Job.from_id(job.id, cluster)
    assert (found.exchange, found.remote_dir, found.local_dir) == (
        "ssh",
        job.remote_dir,
        job.local_dir,
    )
    assert found.script == job.script and found.log_name == job.log_name
    record = records.load(cluster.config.cluster["host"], job.id)
    assert record is not None and record["profile"] == cluster.config.profile
    # fetched in another session
    found.fetch(verbose=False)
    assert jobs.Job.from_id(job.id, cluster).fetched
    assert "Job" in jobs.Job.from_id(job.id, cluster).status()


def test_fetch_waits_for_the_end(cluster: ShellCluster, project: Path) -> None:
    job = imod_hpc.submit(
        write_simulation(project / "run", MFSIM_SERIAL),
        cluster=cluster,
    )
    cluster.states[job.id] = "RUNNING"
    with pytest.raises(ValueError, match="not over"):
        job.fetch()


def test_keep_remote(cluster: ShellCluster, project: Path) -> None:
    runner = ShellCluster(cluster.config.updated(paths__keep_remote=True))
    job = imod_hpc.submit(
        write_simulation(project / "run", MFSIM_SERIAL),
        cluster=runner,
    )
    job.wait(verbose=False)
    assert _remote(job).is_dir()


def test_after_in_the_same_folder(cluster: ShellCluster, project: Path) -> None:
    folder = write_simulation(project / "run", MFSIM_SERIAL)
    first = imod_hpc.submit(folder, cluster=cluster)
    second = imod_hpc.submit(folder, cluster=cluster, after=first)
    assert second.remote_dir == first.remote_dir
    sends = [c for c in cluster.commands if "tar xzf" in c]
    assert len(sends) == 1
    (_remote(first) / "out1.txt").write_bytes(b"1")
    cluster.states[second.id] = "PENDING"
    first.wait(verbose=False)
    assert _remote(first).is_dir()  # the second job still needs it
    cluster.states[second.id] = "COMPLETED"
    (_remote(second) / "out2.txt").write_bytes(b"2")
    second.wait(verbose=False)
    assert (folder / "out1.txt").is_file() and (folder / "out2.txt").is_file()
    assert not _remote(second).exists()


def test_progress_over_ssh(cluster: ShellCluster, project: Path) -> None:
    mfsim = "begin timing\n  tdis6 sim.tdis\nend timing\nbegin models\n  gwf6 gwf.nam flow\nend models\n"
    folder = write_simulation(project / "run", mfsim)
    (folder / "sim.tdis").write_text(
        "begin perioddata\n  365.0 4 1.0\nend perioddata\n"
    )
    job = imod_hpc.submit(folder, cluster=cluster)
    remote = _remote(job)
    (remote / "mfsim.lst").write_bytes((SOLVING.format(1, 3)).encode())
    assert job.progress() == pytest.approx(0.5)  # 2 of 4 time steps done


def test_send_fails_clearly(cluster: ShellCluster, project: Path) -> None:
    runner = ShellCluster(cluster.config.updated(paths__remote_work=""))
    with pytest.raises(ValueError, match="remote_work"):
        imod_hpc.submit(write_simulation(project / "run"), cluster=runner)


def test_python_job_needs_the_shared_drive(
    cluster: ShellCluster, project: Path
) -> None:
    script = project / "build.py"
    script.write_bytes(b"print('hi')\n")
    with pytest.raises(NotImplementedError, match="shared drive"):
        imod_hpc.submit_python(script, cluster=cluster)
