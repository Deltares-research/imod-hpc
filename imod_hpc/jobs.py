"""
Submit work to Slurm and follow it: MODFLOW 6 simulations, shell commands and job
scripts of your own.

Files are exchanged as ``[paths] exchange`` says (see :mod:`imod_hpc.exchange`):
through a shared drive (on Deltares workstations P: is /p on the cluster), where
the job script is written into the run folder and the cluster reads and writes
there, or over ssh, where the folder is sent to the cluster and the results are
fetched when the job is over. With the shared drive, a folder that is not on it is
copied to the ``[paths] staging`` folder first, and the results are copied back
when the job is over.
"""

import dataclasses
import re
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Any

from imod_hpc import exchange, jobscript, mf6, records, runtime
from imod_hpc.cluster import FINAL_STATES, UNREACHABLE, Cluster, unreachable
from imod_hpc.config import Config, load_config
from imod_hpc.exchange import JOB_DIRECTORY, SharedFiles, SshFiles
from imod_hpc.partitions import (
    Placement,
    check_time,
    format_time,
    place,
    time_in_days,
)
from imod_hpc.paths import to_local, to_remote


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


def _hours_minutes(hours: float) -> str:
    minutes = round(hours * 60)
    return f"{minutes // 60}:{minutes % 60:02d}"


def _hours(time: str | None) -> float | None:
    """Hours of a Slurm time; None for no time or UNLIMITED."""
    try:
        return time_in_days(time) * 24 if time else None
    except ValueError:
        return None


def _time_used(details: dict[str, str]) -> str:
    """
    For example "1:20:03 of 6:00:00 (22%)": the elapsed time, and the share of the
    time limit it is, the progress of a job that is no MODFLOW 6 run.
    """
    text = f"{details['elapsed']} of {details['limit']}"
    elapsed, limit = _hours(details["elapsed"]), _hours(details["limit"])
    if elapsed is not None and limit:
        text += f" ({elapsed / limit:.0%})"
    return text


def _describe_progress(done: float, job: "Job", details: dict[str, str]) -> str:
    """
    For example "37% (148 of 400 time steps), about 2:16 to go": the share of the
    time steps done, from the listing; the time to go at the pace so far.
    """
    text = f"{done:.0%}"
    try:
        total = runtime.timesteps(job.local_dir)
        text += f" ({round(done * total)} of {total} time steps)"
    except (OSError, ValueError, IndexError, StopIteration):
        pass
    elapsed = _hours(details.get("elapsed"))
    if details.get("state") == "RUNNING" and elapsed and 0 < done < 1:
        text += f", about {_hours_minutes(elapsed * (1 - done) / done)} to go"
        limit = _hours(details.get("limit"))
        if limit and elapsed / done > limit:
            text += ": MORE than the time limit"
    return text


def _pause(seconds: float, tail: "_LogTail | None") -> None:
    """Sleep, printing the growing log meanwhile if ``tail`` is given."""
    if tail is None:
        time.sleep(seconds)
        return
    end = time.monotonic() + seconds
    while True:
        tail.print_new()
        left = end - time.monotonic()
        if left <= 0:
            return
        time.sleep(min(tail.job.files.tail_seconds, left))


def _find_log(
    job_id: str,
    name: str,
    files: SharedFiles | SshFiles,
    remote: PurePosixPath,
    cluster: Cluster,
) -> str:
    """
    Return the log of a job relative to its folder (or absolute), with %j.

    Looks in the folder and its .imod-hpc folder, where imod-hpc's Python jobs
    write theirs, else asks Slurm for the job's ``--output``.
    """
    logs = files.find([f"*-{job_id}.out", f"{JOB_DIRECTORY}/*-{job_id}.out"])
    if logs:
        return logs[0][: -len(f"{job_id}.out")] + "%j.out"
    out = cluster.run(f"sacct -j {job_id} -X -n -P -o StdOut", check=False)
    stdout = (out.strip().splitlines() or [""])[0].strip()
    if stdout:
        stdout = stdout.replace("%x", name).replace("%u", cluster.config.user)
        folder, _, file = stdout.rpartition("/")
        stdout = f"{folder}/{file.replace(job_id, '%j')}" if folder else file
        if stdout.startswith(f"{remote}/"):
            return stdout[len(f"{remote}/") :]
        if not stdout.startswith("/") or cluster.executor == "local":
            return stdout
        found = to_local(stdout, cluster.config.paths["mounts"])
        if found is not None:
            return found.as_posix()
    return f"{jobscript.safe_name(name)}-%j.out"


class _LogTail:
    """Prints what was added to a job's log since the last call."""

    def __init__(self, job: "Job", lines: int = 0) -> None:
        self.job = job
        self.name: str | None = None
        self.offset = 0
        if lines:
            text = job.log(lines)
            if text:
                print(text, flush=True)
            self.name = job.log_file
            found = job.files.read(self.name, 1 << 62)  # its size only
            self.offset = found[0] if found else 0

    def print_new(self) -> None:
        name = self.job.log_file  # changes when the job is resubmitted
        if name != self.name:
            self.name, self.offset = name, 0
        found = self.job.files.read(name, self.offset)
        if found is None:
            return
        size, data = found
        if size < self.offset:  # a new log: read it from the start next time
            self.offset = 0
            return
        if not data:
            return
        # Leave a partial last line, or a split character, for the next call.
        end = data.rfind(b"\n") + 1
        if end == 0:
            return
        self.offset += end
        text = data[:end].decode(errors="replace").replace("\r\n", "\n")
        print(text, end="", flush=True)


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
        Folder the job runs in, as seen from this machine; with exchange "ssh"
        the folder that was sent, where the results are fetched to.
    remote_dir : PurePosixPath
        The folder on the cluster.
    staged_from : Path, optional
        The original folder, if the run was copied to the staging folder.
    log_name : str
        Name of the log file in ``local_dir``; ``%j`` is the job id.
    script : str, optional
        The job script, relative to ``local_dir``.
    after : list of Job or str
        The jobs this job waits for.
    dependents : list of Job
        Jobs that wait for this job.
    history : list of tuple
        Earlier submissions of this job: (job id, final state, time limit).
    exchange : str
        How the files reach the cluster: "shared" or "ssh"
        (:mod:`imod_hpc.exchange`).
    fetched : bool
        With exchange "ssh": whether the results were fetched.

    A job that is resubmitted (:meth:`resubmit`) keeps its Job object: ``id`` is
    the newest submission.
    """

    id: str
    name: str
    cluster: Cluster = field(repr=False)
    local_dir: Path
    remote_dir: PurePosixPath
    staged_from: Path | None = None
    log_name: str = "slurm-%j.out"
    script: str | None = None
    after: list["Job | str"] = field(default_factory=list, repr=False)
    dependents: list["Job"] = field(default_factory=list, repr=False)
    history: list[tuple[str, str, str]] = field(default_factory=list)
    exchange: str = "shared"
    fetched: bool = False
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
    def files(self) -> SharedFiles | SshFiles:
        """The files of the job's folder: on the cluster until they are fetched."""
        kind = "shared" if self.fetched else self.exchange
        return exchange.files(kind, self.cluster, self.local_dir, self.remote_dir)

    @property
    def log_file(self) -> str:
        """The log, relative to the job's folder (or absolute)."""
        return self.log_name.replace("%j", self.id)

    @property
    def log_path(self) -> Path:
        """The log on this machine; with exchange "ssh" once it is fetched."""
        return self.local_dir / self.log_file

    @property
    def log_location(self) -> str:
        """Where the log is now: on this machine, or host:path on the cluster."""
        if self.exchange == "ssh" and not self.fetched:
            host = self.cluster.config.cluster["host"]
            return f"{host}:{self.remote_dir / self.log_file}"
        return str(self.log_path)

    def log(self, tail: int | None = 50) -> str:
        """Return the last lines of the log (all lines if ``tail`` is None)."""
        found = self.files.read(self.log_file)
        if found is None:
            return ""
        lines = found[1].decode(errors="replace").splitlines()
        return "\n".join(lines[-tail:] if tail else lines)

    def record(self) -> None:
        """Keep a record of the job on this machine (:mod:`imod_hpc.records`)."""
        records.save(
            self.cluster.config.cluster["host"],
            self.id,
            {
                "id": self.id,
                "name": self.name,
                "profile": self.cluster.config.profile,
                "local_dir": str(self.local_dir),
                "remote_dir": str(self.remote_dir),
                "staged_from": str(self.staged_from) if self.staged_from else None,
                "log_name": self.log_name,
                "script": self.script,
                "exchange": self.exchange,
                "fetched": self.fetched,
                "history": self.history,
            },
        )

    def cancel(self) -> None:
        """Cancel the job."""
        self.cluster.cancel(self.id)

    def _script_text(self) -> str:
        if self.script is None:
            raise ValueError(f"Job {self.id} has no job script of imod-hpc")
        return (self.local_dir / self.script).read_text()

    def _sbatch_option(self, option: str) -> str | None:
        match = re.search(
            rf"^#SBATCH --{option}=(\S+)", self._script_text(), re.MULTILINE
        )
        return match.group(1) if match else None

    @property
    def time_limit(self) -> str | None:
        """The time limit of the job script (``--time``)."""
        return self._sbatch_option("time")

    def set_time(self, time: str) -> None:
        """
        Change the time limit of the job while it is pending.

        Slurm does not let users change the time of a running job (on HAL8 the
        servicedesk can).
        """
        self.cluster.update(self.id, TimeLimit=time)
        if self.script is not None:
            path = self.local_dir / self.script
            text = re.sub(
                r"^#SBATCH --time=\S+",
                f"#SBATCH --time={time}",
                path.read_text(),
                flags=re.MULTILINE,
            )
            with open(path, "w", newline="\n") as f:
                f.write(text)

    def progress(self) -> float | None:
        """
        Return the share of the MODFLOW time steps done, from the log.

        None for a job that does not run a MODFLOW 6 simulation in its folder.
        """
        if not (self.local_dir / "mfsim.nam").is_file():
            return None
        # The screen output in the log is buffered and can be lost when the job
        # is killed; the simulation listing files are written as the run goes.
        # Listings older than the job script are from an earlier run.
        texts = self.files.tails([self.log_file], "mfsim*.lst", self.script)
        return max(
            (runtime.progress(text, self.local_dir) for text in texts), default=0.0
        )

    def _safe_progress(self) -> float | None:
        """Progress, or None if the simulation's files cannot be read."""
        try:
            return self.progress()
        except (OSError, ValueError, IndexError, StopIteration):
            return None

    @classmethod
    def from_id(cls, job_id: str, cluster: Cluster | Config | None = None) -> "Job":
        """
        Return the Job of a job id, for example of a job submitted in an earlier
        Python session or on the command line.

        A job submitted from this machine is found from its record
        (:mod:`imod_hpc.records`); another job's run folder comes from Slurm and
        must be on a drive this machine sees.
        """
        runner = _cluster(cluster, {})
        found = cls.from_record(job_id, runner)
        if found is not None:
            return found
        return cls.from_details(job_id, runner.details(job_id), runner)

    @classmethod
    def from_record(cls, job_id: str, cluster: Cluster) -> "Job | None":
        """
        Return the Job of a job submitted from this machine, from its record;
        None if there is none.
        """
        record = records.load(cluster.config.cluster["host"], job_id)
        if record is None:
            return None
        staged = record.get("staged_from")
        return cls(
            job_id,
            record["name"],
            cluster,
            Path(record["local_dir"]),
            PurePosixPath(record["remote_dir"]),
            Path(staged) if staged else None,
            record.get("log_name") or "slurm-%j.out",
            record.get("script"),
            history=[tuple(item) for item in record.get("history", [])],
            exchange=record.get("exchange", "shared"),
            fetched=bool(record.get("fetched")),
        )

    @classmethod
    def from_details(
        cls, job_id: str, details: dict[str, str], cluster: Cluster
    ) -> "Job":
        """
        Return the Job of a job id from its :meth:`Cluster.details`, without
        asking the cluster again.
        """
        found = cls.from_record(job_id, cluster)
        if found is not None:
            return found
        if not details:
            raise ValueError(f"The cluster does not know job {job_id}")
        runner = cluster
        remote = PurePosixPath(details["workdir"])
        local: Path | None
        if runner.executor == "local":
            local = Path(details["workdir"])
        else:
            local = to_local(remote, runner.config.paths["mounts"])
        if local is None:
            raise ValueError(
                f"Job {job_id} runs in {remote}, which is not on a drive this machine "
                "sees ([paths] mounts)"
            )
        name = details["name"]
        log_name = _find_log(job_id, name, SharedFiles(local), remote, runner)
        scripts = sorted(
            (local / JOB_DIRECTORY).glob(f"{jobscript.safe_name(name)}_*.sh")
        )
        script = f"{JOB_DIRECTORY}/{scripts[-1].name}" if scripts else None
        return cls(
            job_id, name, runner, local, remote, log_name=log_name, script=script
        )

    def status(self, lines: int = 10) -> str:
        """
        Return a report of the job: state, time used, progress of a MODFLOW 6
        run, why a pending job waits, and the last ``lines`` lines of the log.
        """
        details = self.cluster.details(self.id)
        state = details.get("state") or self.state()
        text = f"Job {self.id} ({self.name}): {state}"
        if details.get("partition"):
            nodes = details["nodes"]
            text += (
                f" on {details['partition']}, {nodes} node{'s' * (nodes != '1')}, "
                f"{details['cores']} cores"
            )
        rows = []
        if state == "PENDING":
            waiting = details.get("reason") or "-"
            if details.get("start"):
                waiting += f", expected start {details['start']}"
            rows.append(("waiting", waiting))
        elif details.get("elapsed"):
            rows.append(("time", _time_used(details)))
        if state != "PENDING":
            done = self._safe_progress()
            if done is not None:
                rows.append(("progress", _describe_progress(done, self, details)))
        rows.append(("folder", str(self.local_dir)))
        if self.exchange == "ssh":
            host = self.cluster.config.cluster["host"]
            fetched = ", results fetched" if self.fetched else ""
            rows.append(("cluster", f"{host}:{self.remote_dir}{fetched}"))
        rows.append(("log", self.log_location))
        text += "".join(f"\n  {key + ':':10}{value}" for key, value in rows)
        tail = self.log(lines) if lines else ""
        if tail:
            text += f"\n\nLast lines of the log:\n{tail}"
        return text

    def follow(self, poll_seconds: float | None = None, lines: int = 10) -> "Job":
        """
        Print the log as it grows, until the job is over.

        Prints the last ``lines`` lines first. Ctrl-C stops following; the job
        goes on. Python prints in a job appear at once with ``flush=True`` or
        ``python -u``, else in batches.
        """
        poll = poll_seconds or self.cluster.config.wait.get("poll_seconds", 30)
        tail = _LogTail(self, lines)
        while not self.done():
            _pause(poll, tail)
        tail.print_new()
        return self

    def longer_time(self, safety: float | None = None) -> str:
        """
        Return the time a timed-out job needs, from how far it got.

        The time limit divided by the share of the time steps done is the time
        of the whole run; times ``safety`` (``[wait] resubmit_safety``), and at
        least 1.5 times the old limit. Without progress (not a MODFLOW run, or no
        time step done): twice the old limit.

        Raises
        ------
        JobFailed
            If the run needs more than the time limit of its partition.
        """
        safety = safety or self.cluster.config.wait.get("resubmit_safety", 1.25)
        old = time_in_days(self.time_limit or "0") * 24.0
        done = self.progress()
        if done:
            needed = old / done
            hours = max(needed * safety, 1.5 * old)
        else:
            needed, hours = 0.0, 2.0 * old
        partition = self._sbatch_option("partition")
        known = {p.name: p for p in self.cluster.partitions()}
        if partition in known and hours > known[partition].max_days * 24.0:
            limit = known[partition].max_days * 24.0
            if needed >= limit or old >= limit:
                raise JobFailed(
                    f"Job {self.id} ({self.name}) needs about {needed or hours:.1f} hours, "
                    f"more than the limit of partition {partition} ({limit:g} hours). "
                    "Use more cores (split the model), a partition with a longer limit, "
                    "or split the run in time and chain the parts (imod_hpc.chain)."
                )
            hours = limit
        return format_time(hours)

    def resubmit(self, time: str | None = None) -> "Job":
        """
        Submit the job again, with a longer time.

        MODFLOW 6 cannot continue a run: the run starts from the start again.
        Jobs waiting for this job (submitted with ``after``) now wait for the new
        submission.

        Parameters
        ----------
        time : str, optional
            The new time limit; defaults to :meth:`longer_time`.

        Returns
        -------
        Job
            This job, with the id of the new submission.
        """
        time = time or self.longer_time()
        text = re.sub(
            r"^#SBATCH --time=\S+",
            f"#SBATCH --time={time}",
            self._script_text(),
            flags=re.MULTILINE,
        )
        relative = _put_script(
            self.cluster,
            self.exchange,
            self.local_dir,
            self.remote_dir,
            self.name,
            text,
        )
        old_id, old_state, old_time = self.id, self.state(), self.time_limit or ""
        self.id = self.cluster.sbatch(
            f"{self.remote_dir}/{relative}",
            str(self.remote_dir),
            dependency(*self.after) if self.after else None,
        )
        self.script = relative
        self._final_state = None
        self.history.append((old_id, old_state, old_time))
        self.record()
        print(
            f"imod-hpc: job {old_id} ({self.name}) ended {old_state} after {old_time}; "
            f"submitted again as job {self.id} with time {time}",
            flush=True,
        )
        for job in self.dependents:
            if job.state() == "PENDING":
                job.cluster.update(job.id, Dependency=dependency(*job.after) or "")
        return self

    def _repair(self, resubmit: int) -> bool:
        """
        Resubmit timed-out jobs this job waits for; return whether any was.
        """
        repaired = False
        for parent in self.after:
            if not isinstance(parent, Job):
                continue
            state = parent.state()
            if state == "TIMEOUT" and len(parent.history) < resubmit:
                parent.resubmit()
                repaired = True
            elif state == "PENDING":
                repaired = parent._repair(resubmit) or repaired
        return repaired

    def wait(
        self,
        poll_seconds: float | None = None,
        check: bool = True,
        verbose: bool = True,
        resubmit: int | None = None,
        follow: bool = False,
    ) -> "Job":
        """
        Wait until the job is over.

        While a MODFLOW 6 run runs, ``verbose`` prints how many of its time steps
        are done, each whole percent; ``follow`` prints the job log instead, as it
        grows (as :meth:`follow`).

        A job killed at its time limit (TIMEOUT) is submitted again with a longer
        time (:meth:`resubmit`), and so is a job this job waits for. Staged results
        are copied back. Ctrl-C cancels the job if ``[wait] cancel_on_interrupt``
        is true.

        Parameters
        ----------
        poll_seconds : float, optional
            Seconds between status checks; defaults to ``[wait] poll_seconds``.
        check : bool, optional
            Raise :class:`JobFailed` unless the job completed.
        verbose : bool, optional
            Print every change of state, and the progress of a MODFLOW 6 run.
        resubmit : int, optional
            Submit a job again at most this many times after a TIMEOUT; defaults
            to ``[wait] resubmit``. 0 never resubmits.
        follow : bool, optional
            Print the job log as it grows.

        Returns
        -------
        Job
        """
        settings = self.cluster.config.wait
        poll = poll_seconds or settings.get("poll_seconds", 30)
        if resubmit is None:
            resubmit = int(settings.get("resubmit", 0))
        last = None
        percent = None
        tail = _LogTail(self) if follow else None
        try:
            while True:
                try:
                    state = self.state()
                except UNREACHABLE as error:  # a slow or lost connection: wait on
                    if verbose:
                        print(
                            f"imod-hpc: could not reach the cluster "
                            f"({unreachable(error)}), trying again",
                            flush=True,
                        )
                    _pause(poll, tail)
                    continue
                if verbose and state != last:
                    print(f"imod-hpc: job {self.id} ({self.name}) {state}", flush=True)
                    last = state
                if verbose and tail is None and state == "RUNNING":
                    done = self._safe_progress()
                    if done and int(done * 100) != percent:
                        percent = int(done * 100)
                        print(
                            f"imod-hpc: job {self.id} ({self.name}) "
                            f"{_describe_progress(done, self, {})}",
                            flush=True,
                        )
                if state == "TIMEOUT" and len(self.history) < resubmit:
                    self.resubmit()
                    continue
                if state in FINAL_STATES:
                    break
                if state == "PENDING" and "DependencyNeverSatisfied" in (
                    self.cluster.reason(self.id)
                ):
                    if not (resubmit and self._repair(resubmit)):
                        self._never_starts(check, verbose)
                        return self
                _pause(poll, tail)
            if tail is not None:
                tail.print_new()
        except KeyboardInterrupt:
            if settings.get("cancel_on_interrupt", True):
                print(f"imod-hpc: cancelling job {self.id}", flush=True)
                self.cancel()
            raise
        self.fetch(verbose=verbose)
        if check and not self.ok:
            raise JobFailed(
                f"Job {self.id} ({self.name}) ended {self.state()}, log "
                f"{self.log_location}:\n{self.log(40)}"
            )
        return self

    def _never_starts(self, check: bool, verbose: bool) -> None:
        """Cancel a job whose dependency failed; raise JobFailed if ``check``."""
        parents = [
            f"{p.id} ({p.name}) {p.state()}" if isinstance(p, Job) else str(p)
            for p in self.after
        ]
        message = (
            f"Job {self.id} ({self.name}) can never start: a job it waits for did not "
            f"succeed ({', '.join(parents) or 'see squeue'}). Cancelled it."
        )
        self.cancel()
        self._final_state = "CANCELLED"
        if verbose:
            print(f"imod-hpc: {message}", flush=True)
        if check:
            failed = [p for p in self.after if isinstance(p, Job) and not p.ok]
            logs = "".join(
                f"\nLog of job {p.id}, {p.log_location}:\n{p.log(20)}" for p in failed
            )
            raise JobFailed(message + logs)

    def fetch(self, remove_staging: bool = True, verbose: bool = True) -> None:
        """
        Bring the results to the original folder.

        A run sent over ssh: fetch the files the job wrote, then remove the folder
        on the cluster, unless ``[paths] keep_remote`` is true or a job that is not
        over yet waits for this one in the same folder. A staged run: copy the
        staging folder back, and remove it. Does nothing for a run on the shared
        drive, or one already fetched.

        Parameters
        ----------
        remove_staging : bool, optional
            Remove the staging folder, or the folder on the cluster, afterwards.
        verbose : bool, optional
            Print what was fetched.
        """
        if self.exchange == "ssh":
            if self.fetched:
                return
            if not self.done():
                raise ValueError(
                    f"Job {self.id} ({self.name}) is not over: fetch its results after it"
                )
            try:
                exchange.fetch(self.cluster, self.remote_dir, self.local_dir, verbose)
            except UNREACHABLE as error:
                raise JobFailed(
                    f"{error}\nThe results are still on the cluster: fetch them later "
                    f"with job.fetch() or imod-hpc fetch {self.id}"
                ) from error
            self.fetched = True
            busy = any(
                job.remote_dir == self.remote_dir and not job.done()
                for job in self.dependents
            )
            keep = self.cluster.config.paths.get("keep_remote", False)
            if remove_staging and not keep and not busy:
                exchange.remove(self.cluster, self.remote_dir)
            self.record()
            return
        if self.staged_from is None or not self.local_dir.exists():
            return
        shutil.copytree(self.local_dir, self.staged_from, dirs_exist_ok=True)
        if remove_staging:
            remove_tree(self.local_dir)
            self.local_dir = self.staged_from
            self.staged_from = None
            self.record()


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
    if job["time"] == "auto":
        raise ValueError(
            'time="auto" estimates MODFLOW 6 simulations only: give a time for other jobs'
        )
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

    With ``[paths] exchange = "ssh"`` the folder is sent to the cluster
    (:func:`imod_hpc.exchange.send`).

    Parameters
    ----------
    folder : str or Path
    cluster : Cluster
    stage : bool, optional
        None: copy to the staging folder only if the cluster cannot see ``folder``.
        True: always copy. Not used with exchange "ssh".

    Returns
    -------
    tuple
        (local run folder, cluster run folder, original folder if copied)
    """
    # absolute, not resolve: resolve turns a mapped drive (P:) into its UNC path
    folder = Path(folder).absolute()
    if exchange.kind(cluster) == "ssh":
        if not folder.is_dir():
            raise FileNotFoundError(f"Folder not found: {folder}")
        return folder, exchange.send(folder, cluster), None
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
    directory.mkdir(parents=True, exist_ok=True)
    path = (
        directory / f"{jobscript.safe_name(name)}_{datetime.now():%Y%m%d_%H%M%S_%f}.sh"
    )
    with open(path, "w", newline="\n") as f:
        f.write(text)
    return f"{JOB_DIRECTORY}/{path.name}"


def _put_script(
    cluster: Cluster,
    kind: str,
    local_dir: Path,
    remote_dir: PurePosixPath,
    name: str,
    text: str,
) -> str:
    """
    Write a job script into the run folder, and with exchange "ssh" also into
    the folder on the cluster; return its path relative to the folder.
    """
    relative = _write_script(local_dir, name, text)
    if kind == "ssh":
        exchange.upload(cluster, remote_dir, relative, text)
    return relative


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
    kind = exchange.kind(runner)
    parents: list[Job | str] = []
    if after is not None and not (isinstance(after, str) and ":" in after):
        parents = list(after) if isinstance(after, list) else [after]
    # Over ssh, a job after another in the same folder runs where that one runs:
    # sending again would overwrite its files.
    same = [
        parent
        for parent in parents
        if isinstance(parent, Job)
        and kind == "ssh"
        and parent.exchange == "ssh"
        and parent.cluster.config.cluster["host"] == runner.config.cluster["host"]
        and parent.local_dir == Path(folder).absolute()
        and not parent.fetched
    ]
    if same:
        local, remote, staged = same[0].local_dir, same[0].remote_dir, None
    else:
        local, remote, staged = prepare_folder(folder, runner, stage)
    name = name or Path(folder).name
    relative = _put_script(runner, kind, local, remote, name, script)
    job_id = runner.sbatch(f"{remote}/{relative}", str(remote), _dependency(after))
    job = Job(
        job_id,
        name,
        runner,
        local,
        remote,
        staged,
        log_name,
        relative,
        parents,
        exchange=kind,
    )
    for parent in parents:
        if isinstance(parent, Job):
            parent.dependents.append(job)
    job.record()
    return job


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
        A written simulation, or its folder. With ``after``, the folder may be
        written by a job this one waits for, such as a build job
        (:func:`imod_hpc.submit_python`); then give ``ntasks`` and a time.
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
        ``time="auto"`` estimates the time (:func:`imod_hpc.estimate`), from a
        finished run of a similar model if ``reference=`` gives its folder.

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
    folder = mf6.directory_of(simulation, written=after is None)
    written = (folder / "mfsim.nam").is_file()
    if not written and ntasks is None:
        raise ValueError(
            f"{folder} has no mfsim.nam yet: give ntasks, the number of MPI processes "
            "(the number of partitions of a split simulation, else 1)."
        )
    n = ntasks or mf6.n_processes(folder)
    runner = _cluster(cluster, settings)
    if runner.config.job["time"] == "auto" and not written:
        raise ValueError(
            f'{folder} has no mfsim.nam yet, so time="auto" cannot estimate the run: '
            "give a time."
        )
    if runner.config.job["time"] == "auto":
        found = runtime.estimate(folder, n, runner.config.job.get("reference") or None)
        print(f"imod-hpc: {found}", flush=True)
        runner = Cluster(runner.config.updated(time=found.time))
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
