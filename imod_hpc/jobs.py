"""
Submit work to Slurm and follow it: MODFLOW 6 simulations, shell commands and job
scripts of your own.

Files are exchanged through a shared drive (on Deltares workstations P: is /p on
the cluster): the job script is written into the run folder, and the cluster reads
and writes there. A folder that is not on the shared drive is copied to the
``[paths] staging`` folder first, and the results are copied back when the job is
over.
"""

import dataclasses
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Any

from imod_hpc import jobscript, mf6
from imod_hpc.cluster import FINAL_STATES, Cluster
from imod_hpc.config import Config, load_config
from imod_hpc.partitions import Placement, check_time, place
from imod_hpc.paths import to_remote

JOB_DIRECTORY = ".imod-hpc"  # job scripts, inside the run folder


class JobFailed(RuntimeError):
    pass


def remove_tree(path: Path, attempts: int = 5) -> bool:
    """
    Remove a folder, retrying a few times.

    On a network drive (SMB) a folder can often not be removed right after its
    files, while their deletion is still pending.

    Returns
    -------
    bool
        Whether the folder is gone.
    """
    for attempt in range(attempts):
        shutil.rmtree(path, ignore_errors=True)
        if not path.exists():
            return True
        time.sleep(0.5 * (attempt + 1))
    return not path.exists()


@dataclass
class Job:
    """
    A submitted Slurm job.

    Parameters
    ----------
    id : str
        Slurm job id.
    name : str
        Job name.
    cluster : Cluster
    local_dir : Path
        Folder the job runs in, as seen from this machine.
    remote_dir : PurePosixPath
        The same folder on the cluster.
    staged_from : Path, optional
        The original folder, if the run was copied to the staging folder.
    log_name : str
        Name of the log file in ``local_dir``; ``%j`` is the job id.
    """

    id: str
    name: str
    cluster: Cluster = field(repr=False)
    local_dir: Path
    remote_dir: PurePosixPath
    staged_from: Path | None = None
    log_name: str = "slurm-%j.out"
    _final_state: str | None = field(default=None, repr=False)

    def state(self) -> str:
        """Return the Slurm state: PENDING, RUNNING, COMPLETED, FAILED, ..."""
        if self._final_state is not None:
            return self._final_state
        state = self.cluster.state(self.id)
        if state in FINAL_STATES:
            self._final_state = state
        return state

    def done(self) -> bool:
        """Return whether the job is over, successful or not."""
        return self.state() in FINAL_STATES

    @property
    def ok(self) -> bool:
        """Whether the job completed successfully."""
        return self.state() == "COMPLETED"

    @property
    def log_path(self) -> Path:
        return self.local_dir / self.log_name.replace("%j", self.id)

    def log(self, tail: int | None = 50) -> str:
        """Return the last lines of the log (all lines if ``tail`` is None)."""
        if not self.log_path.is_file():
            return ""
        lines = self.log_path.read_text(errors="replace").splitlines()
        return "\n".join(lines[-tail:] if tail else lines)

    def cancel(self) -> None:
        """Cancel the job."""
        self.cluster.cancel(self.id)

    def wait(
        self,
        poll_seconds: float | None = None,
        check: bool = True,
        verbose: bool = True,
    ) -> "Job":
        """
        Wait until the job is over.

        Staged results are copied back. Ctrl-C cancels the job if ``[wait]
        cancel_on_interrupt`` is true.

        Parameters
        ----------
        poll_seconds : float, optional
            Seconds between status checks; defaults to ``[wait] poll_seconds``.
        check : bool, optional
            Raise :class:`JobFailed` unless the job completed.
        verbose : bool, optional
            Print every change of state.

        Returns
        -------
        Job
        """
        settings = self.cluster.config.wait
        poll = poll_seconds or settings.get("poll_seconds", 30)
        last = None
        try:
            while True:
                state = self.state()
                if verbose and state != last:
                    print(f"imod-hpc: job {self.id} ({self.name}) {state}", flush=True)
                    last = state
                if state in FINAL_STATES:
                    break
                time.sleep(poll)
        except KeyboardInterrupt:
            if settings.get("cancel_on_interrupt", True):
                print(f"imod-hpc: cancelling job {self.id}", flush=True)
                self.cancel()
            raise
        self.fetch()
        if check and not self.ok:
            raise JobFailed(
                f"Job {self.id} ({self.name}) ended {self.state()}, log {self.log_path}:\n"
                f"{self.log(40)}"
            )
        return self

    def fetch(self, remove_staging: bool = True) -> None:
        """
        Copy the results of a staged run back to the original folder.

        Does nothing for a run that was not staged.
        """
        if self.staged_from is None or not self.local_dir.exists():
            return
        shutil.copytree(self.local_dir, self.staged_from, dirs_exist_ok=True)
        if remove_staging:
            remove_tree(self.local_dir)
            self.local_dir = self.staged_from
            self.staged_from = None


def dependency(*jobs: Job | str | None, kind: str = "afterok") -> str | None:
    """
    Return a Slurm dependency: start after all given jobs (or job ids).

    Parameters
    ----------
    *jobs : Job or str
    kind : str, optional
        "afterok" (default; only if all succeeded), "afterany", "afternotok", ...

    Returns
    -------
    str or None
        None if no jobs are given.
    """
    ids = [
        job.id if isinstance(job, Job) else str(job) for job in jobs if job is not None
    ]
    return f"{kind}:" + ":".join(ids) if ids else None


def _placement(cluster: Cluster, cores: int) -> Placement:
    job = cluster.config.job
    candidates = (
        cluster.auto_partitions()
        if job["partition"] == "auto"
        else cluster.partitions()
    )
    placement = place(cores, job["partition"], job.get("memory_gb") or 0, candidates)
    check_time(placement, job["time"], cluster.partitions())
    return placement


def _remote(path: Path, cluster: Cluster) -> PurePosixPath | None:
    if cluster.executor == "local":  # on the cluster, local paths are cluster paths
        return PurePosixPath(path.absolute().as_posix())
    return to_remote(path, cluster.config.paths["mounts"])


def prepare_folder(
    folder: str | Path, cluster: Cluster, stage: bool | None = None
) -> tuple[Path, PurePosixPath, Path | None]:
    """
    Make sure the cluster can see a folder.

    Parameters
    ----------
    folder : str or Path
    cluster : Cluster
    stage : bool, optional
        None: copy to the staging folder only if the cluster cannot see ``folder``.
        True: always copy.

    Returns
    -------
    tuple
        (local run folder, cluster run folder, original folder if copied)
    """
    # absolute, not resolve: resolve turns a mapped drive (P:) into its UNC path
    folder = Path(folder).absolute()
    remote = _remote(folder, cluster)
    if remote is not None and not stage:
        return folder, remote, None
    staging = cluster.config.paths.get("staging")
    if not staging:
        mounts = ", ".join(cluster.config.paths["mounts"])
        raise ValueError(
            f"{folder} is not on a drive the cluster can see ({mounts}). Write the "
            "simulation there, or set [paths] staging in ~/.imod-hpc.toml to a folder on it."
        )
    target = Path(staging) / f"{folder.name}_{datetime.now():%Y%m%d_%H%M%S_%f}"
    remote = _remote(target, cluster)
    if remote is None:
        raise ValueError(
            f"[paths] staging {staging} is not on a drive the cluster can see"
        )
    shutil.copytree(folder, target, ignore=shutil.ignore_patterns(JOB_DIRECTORY))
    return target, remote, folder


def _write_script(local_dir: Path, name: str, text: str) -> str:
    directory = local_dir / JOB_DIRECTORY
    directory.mkdir(exist_ok=True)
    path = (
        directory / f"{jobscript.safe_name(name)}_{datetime.now():%Y%m%d_%H%M%S_%f}.sh"
    )
    with open(path, "w", newline="\n") as f:
        f.write(text)
    return f"{JOB_DIRECTORY}/{path.name}"


def _cluster(cluster: Cluster | Config | None, settings: dict[str, Any]) -> Cluster:
    if isinstance(cluster, Cluster):
        return Cluster(cluster.config.updated(**settings)) if settings else cluster
    if isinstance(cluster, Config):
        return Cluster(cluster.updated(**settings))
    return Cluster(load_config(**settings))


def _dependency(after: Job | str | list[Job | str] | None) -> str | None:
    if after is None:
        return None
    if isinstance(after, str) and ":" in after:  # already a Slurm dependency
        return after
    items = after if isinstance(after, list) else [after]
    return dependency(*items)


def submit_script(
    script: str,
    folder: str | Path,
    name: str | None = None,
    *,
    cluster: Cluster | Config | None = None,
    after: Job | str | list[Job | str] | None = None,
    stage: bool | None = None,
    log_name: str = "slurm-%j.out",
) -> Job:
    """
    Submit a job script of your own.

    Parameters
    ----------
    script : str
        Text of the job script (bash with ``#SBATCH`` lines).
    folder : str or Path
        Folder the job runs in.
    name : str, optional
        Defaults to the folder name.
    cluster : Cluster or Config, optional
    after : Job, str or list, optional
        Start after these jobs (or job ids) succeeded, or a Slurm dependency
        such as ``"afterany:1234"``.
    stage : bool, optional
        See :func:`prepare_folder`.
    log_name : str, optional
        The log file the script writes (its ``--output``).

    Returns
    -------
    Job
    """
    runner = _cluster(cluster, {})
    local, remote, staged = prepare_folder(folder, runner, stage)
    name = name or Path(folder).name
    relative = _write_script(local, name, script)
    job_id = runner.sbatch(f"{remote}/{relative}", str(remote), _dependency(after))
    return Job(job_id, name, runner, local, remote, staged, log_name)


def submit_command(
    commands: str | list[str],
    folder: str | Path,
    *,
    ntasks: int = 1,
    cpus_per_task: int = 1,
    name: str | None = None,
    modules: list[str] | None = None,
    cluster: Cluster | Config | None = None,
    after: Job | str | list[Job | str] | None = None,
    stage: bool | None = None,
    **settings: Any,
) -> Job:
    """
    Run shell commands in a folder on a compute node.

    Parameters
    ----------
    commands : str or list of str
        Shell lines, for example ``"pixi run python run.py"``.
    folder : str or Path
        Folder the commands run in.
    ntasks : int, optional
        MPI tasks (start them with ``srun`` in the commands).
    cpus_per_task : int, optional
        Cores per task, for example for a multi-threaded Python script.
    name : str, optional
    modules : list of str, optional
        Modules to load. Defaults to none: the MODFLOW module is only loaded
        for MODFLOW runs.
    cluster : Cluster or Config, optional
    after : Job, str or list, optional
        See :func:`submit_script`.
    stage : bool, optional
        See :func:`prepare_folder`.
    **settings
        Job settings: partition, time, memory_gb, account, setup, ...

    Returns
    -------
    Job
    """
    runner = _cluster(cluster, settings)
    job = runner.config.job
    name = name or job.get("job_name") or f"imodhpc_{Path(folder).name}"
    placement = dataclasses.replace(
        _placement(runner, ntasks * cpus_per_task), ntasks=ntasks
    )
    lines = [commands] if isinstance(commands, str) else list(commands)
    log_name = f"{jobscript.safe_name(name)}-%j.out"
    text = jobscript.render(
        name, placement, job["time"], log_name, job, lines, cpus_per_task, modules or []
    )
    return submit_script(
        text, folder, name, cluster=runner, after=after, stage=stage, log_name=log_name
    )


def submit(
    simulation: Any,
    *,
    ntasks: int | None = None,
    name: str | None = None,
    cluster: Cluster | Config | None = None,
    after: Job | str | list[Job | str] | None = None,
    stage: bool | None = None,
    **settings: Any,
) -> Job:
    """
    Submit a written MODFLOW 6 simulation and return without waiting.

    Parameters
    ----------
    simulation : imod.mf6.Modflow6Simulation, str or Path
        A written simulation, or its folder.
    ntasks : int, optional
        MPI processes. Defaults to one per flow model in mfsim.nam, so a
        simulation split with :meth:`imod.mf6.Modflow6Simulation.split` runs in
        parallel.
    name : str, optional
        Job name; defaults to ``imodhpc_<folder name>``.
    cluster : Cluster or Config, optional
    after : Job, str or list, optional
        Start after these jobs succeeded, see :func:`submit_script`.
    stage : bool, optional
        See :func:`prepare_folder`.
    **settings
        Job settings: partition, time, memory_gb, modules, mf6, account, ...

    Returns
    -------
    Job

    Examples
    --------
    >>> simulation.write("P:/project/run1")
    >>> job = imod_hpc.submit(simulation, time="0-04:00:00")
    >>> job.wait()
    >>> head = simulation.open_head()
    """
    folder = mf6.directory_of(simulation)
    n = ntasks or mf6.n_processes(folder)
    runner = _cluster(cluster, settings)
    job = runner.config.job
    name = name or job.get("job_name") or f"imodhpc_{folder.name}"
    placement = _placement(runner, n)
    log_name = f"{jobscript.safe_name(name)}-%j.out"
    text = jobscript.render(
        name,
        placement,
        job["time"],
        log_name,
        job,
        jobscript.mf6_commands(job["mf6"], n, job["mpi_launcher"]),
    )
    return submit_script(
        text, folder, name, cluster=runner, after=after, stage=stage, log_name=log_name
    )


def run(simulation: Any, **kwargs: Any) -> Job:
    """
    Run a written MODFLOW 6 simulation on the cluster and wait until it is done.

    The counterpart of :meth:`imod.mf6.Modflow6Simulation.run`. Takes the arguments
    of :func:`submit`.

    Returns
    -------
    Job
    """
    return submit(simulation, **kwargs).wait()


def chain(simulations: list[Any], **kwargs: Any) -> list[Job]:
    """
    Submit simulations that run one after another, each after the previous succeeded.

    Takes the arguments of :func:`submit`; ``after`` applies to the first.

    Returns
    -------
    list of Job
    """
    jobs: list[Job] = []
    after = kwargs.pop("after", None)
    for simulation in simulations:
        jobs.append(submit(simulation, after=jobs[-1] if jobs else after, **kwargs))
    return jobs
