"""
Slurm commands, run over ssh from a workstation or directly on the cluster.
"""

import re
import shlex
import shutil
import subprocess
import warnings
from typing import Any

from imod_hpc.config import Config, load_config
from imod_hpc.partitions import TEST, Partition, parse_sinfo, partitions_from_config

# Slurm job states (sacct) that mean the job is over.
FINAL_STATES = {
    "BOOT_FAIL",
    "CANCELLED",
    "COMPLETED",
    "DEADLINE",
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "REVOKED",
    "TIMEOUT",
}


_KEYS: tuple[str, ...] = (
    "name",
    "state",
    "partition",
    "nodes",
    "cores",
    "elapsed",
    "limit",
)
_KEYS += ("workdir", "reason", "start")
_SQUEUE = "%j|%T|%P|%D|%C|%M|%l|%Z|%r|%S"
_SACCT = "JobName,State,Partition,NNodes,NCPUS,Elapsed,Timelimit,WorkDir,Start"


def _details(lines: list[str]) -> dict[str, str]:
    """Parse the first line of squeue or sacct output in the order of _KEYS."""
    if not lines:
        return {}
    values = lines[0].split("|")
    if len(values) != len(_KEYS):
        return {}
    found = dict(zip(_KEYS, (value.strip() for value in values), strict=True))
    # sacct: "CANCELLED by 1234", "COMPLETED+"
    found["state"] = (found["state"].split() or [""])[0].rstrip("+")
    for key in ("reason", "start"):
        if found[key] in ("None", "N/A", "Unknown"):
            found[key] = ""
    return found


class SlurmError(RuntimeError):
    pass


# What a command on the cluster raises when the cluster cannot be reached.
UNREACHABLE = (SlurmError, OSError, subprocess.TimeoutExpired)


def unreachable(error: BaseException) -> str:
    """
    Return why the cluster could not be reached, in a few words, from one of the
    :data:`UNREACHABLE` errors.
    """
    if isinstance(error, subprocess.TimeoutExpired):
        return f"no answer in {error.timeout:g} s"
    lines = str(error).strip().splitlines()
    return lines[-1].strip() if lines else type(error).__name__


class Cluster:
    """
    Runs Slurm commands on a cluster.

    Parameters
    ----------
    config : Config, optional
        Settings; defaults to :func:`imod_hpc.load_config`. With ``[cluster]
        executor = "auto"`` the commands run locally if ``sbatch`` is on PATH (on
        the cluster itself), otherwise over ssh.

    Examples
    --------
    >>> cluster = Cluster()
    >>> print(cluster.queue())
    """

    def __init__(self, config: Config | None = None) -> None:
        self.config = config if config is not None else load_config()
        executor = self.config.cluster.get("executor", "auto")
        if executor == "auto":
            executor = "local" if shutil.which("sbatch") else "ssh"
        if executor not in ("local", "ssh"):
            raise ValueError(
                f"executor must be 'auto', 'local' or 'ssh', not {executor!r}"
            )
        self.executor = executor
        self._partitions: list[Partition] | None = None

    def __repr__(self) -> str:
        where = "local" if self.executor == "local" else self.config.cluster["host"]
        return f"Cluster({where!r})"

    def _command(self, command: str) -> list[str]:
        if self.executor == "local":
            return ["bash", "-lc", command]
        cluster = self.config.cluster
        # A login shell, so that "module" and the Slurm commands are found.
        return [
            cluster.get("ssh", "ssh"),
            *cluster.get("ssh_options", []),
            f"{self.config.user}@{cluster['host']}",
            "bash -lc " + shlex.quote(command),
        ]

    def run(self, command: str, check: bool = True, timeout: float | None = 120) -> str:
        """
        Run a shell command on the cluster's login node and return its output.

        The login node is for managing jobs only: do not compute there.
        """
        result = subprocess.run(
            self._command(command), capture_output=True, text=True, timeout=timeout
        )
        if check and result.returncode != 0:
            message = result.stderr.strip() or result.stdout.strip()
            raise SlurmError(f"{command!r} failed ({result.returncode}):\n{message}")
        return result.stdout

    def run_bytes(
        self, command: str, timeout: float | None = 120
    ) -> tuple[int, bytes, str]:
        """
        Run a shell command on the login node; return its exit code, its output
        as bytes and its error output.
        """
        result = subprocess.run(
            self._command(command), capture_output=True, timeout=timeout
        )
        return result.returncode, result.stdout, result.stderr.decode(errors="replace")

    def process(self, command: str, **kwargs: Any) -> "subprocess.Popen[bytes]":
        """
        Start a shell command on the login node and return the process, for
        streaming data to or from it (``stdin=subprocess.PIPE`` or
        ``stdout=subprocess.PIPE``).
        """
        return subprocess.Popen(self._command(command), **kwargs)

    def sbatch(
        self,
        script: str,
        workdir: str,
        dependency: str | None = None,
        extra: list[str] | None = None,
    ) -> str:
        """
        Submit a job script and return the job id.

        Parameters
        ----------
        script : str
            Cluster path of the job script.
        workdir : str
            Cluster path of the folder the job runs in.
        dependency : str, optional
            Slurm dependency, for example ``"afterok:1234"``.
        extra : list of str, optional
            Extra sbatch arguments.

        Returns
        -------
        str
        """
        args = ["sbatch", "--parsable", f"--chdir={shlex.quote(workdir)}"]
        if dependency:
            args.append(f"--dependency={dependency}")
        args += [shlex.quote(arg) for arg in extra or []]
        args.append(shlex.quote(script))
        lines = self.run(" ".join(args)).strip().splitlines()
        if not lines:
            raise SlurmError("sbatch returned no job id")
        return lines[-1].split(";")[0].strip()

    def state(self, job_id: str) -> str:
        """
        Return the Slurm state of a job: PENDING, RUNNING, COMPLETED, FAILED, ...
        """
        out = self.run(f"sacct -j {job_id} -X -n -P -o State", check=False).strip()
        if out:
            return out.splitlines()[0].split()[0].rstrip("+")
        # Right after submission sacct may not know the job yet.
        out = self.run(f"squeue -h -j {job_id} -o %T", check=False).strip()
        return out.splitlines()[0] if out else "UNKNOWN"

    def details(self, job_id: str) -> dict[str, str]:
        """
        Return the details of a job, from ``squeue`` while it is in the queue,
        else from ``sacct``.

        Returns
        -------
        dict
            ``name``, ``state``, ``partition``, ``nodes``, ``cores``, ``elapsed``,
            ``limit`` (Slurm times), ``workdir`` (cluster path), ``reason`` (why
            a pending job waits) and ``start`` (expected or actual start); empty
            if the cluster does not know the job.
        """
        out = self.run(f"squeue -h -j {job_id} -o '{_SQUEUE}'", check=False)
        found = _details(out.strip().splitlines()[:1])
        if found:
            return found
        # A job that is over waits for nothing: no reason.
        out = self.run(f"sacct -j {job_id} -X -n -P -o {_SACCT}", check=False)
        lines = [
            f"{line.rsplit('|', 1)[0]}||{line.rsplit('|', 1)[-1]}"
            for line in out.strip().splitlines()[:1]
        ]
        return _details(lines)

    def queued(self) -> dict[str, dict[str, str]]:
        """
        Return the details of this user's jobs in the queue, by job id, as
        :meth:`details`, in one call.
        """
        # Checked: a failed ssh connection must not look like an empty queue.
        out = self.run(f"squeue -h -u {self.config.user} -o '%i|{_SQUEUE}'")
        found = {}
        for line in out.strip().splitlines():
            job_id, _, rest = line.partition("|")
            details = _details([rest])
            if details:
                found[job_id.strip()] = details
        return found

    def partitions(self, refresh: bool = False) -> list[Partition]:
        """
        Return the partitions of the cluster.

        Read from ``sinfo`` once per Cluster (``refresh`` reads again). The built-in
        table, or the ``[partitions]`` settings, are used if discovery is off or
        fails, and fill in partitions whose nodes are created on demand.
        """
        if self._partitions is not None and not refresh:
            return self._partitions
        fallback = partitions_from_config(self.config.data)
        if "partitions" not in self.config.data:
            fallback = fallback + [TEST]
        found: list[Partition] = []
        if (
            self.config.cluster.get("discover_partitions", True)
            and "partitions" not in self.config.data
        ):
            try:
                found = parse_sinfo(self.run('sinfo -h -o "%P|%c|%m|%l"'), fallback)
            except UNREACHABLE as error:
                warnings.warn(
                    f"Could not read the partitions with sinfo, using the built-in table: {error}",
                    stacklevel=2,
                )
        self._partitions = found or fallback
        return self._partitions

    def auto_partitions(self) -> list[Partition]:
        """Return the partitions the "auto" choice may use (``[cluster] auto_partitions``)."""
        pattern = re.compile(self.config.cluster.get("auto_partitions") or ".*")
        return [p for p in self.partitions() if pattern.search(p.name)]

    def cancel(self, job_id: str) -> None:
        """Cancel a job."""
        self.run(f"scancel {job_id}", check=False)

    def update(self, job_id: str, **fields: str) -> None:
        """
        Change a pending job, for example ``update(id, TimeLimit="2-00:00:00")``.

        Slurm lets users change their pending jobs only: the time limit of a
        running job can only be changed by the administrators.
        """
        settings = " ".join(
            f"{key}={shlex.quote(value)}" for key, value in fields.items()
        )
        self.run(f"scontrol update JobId={job_id} {settings}")

    def reason(self, job_id: str) -> str:
        """Return why a pending job waits (``squeue`` reason), or "" if it does not."""
        return self.run(f"squeue -h -j {job_id} -o %r", check=False).strip()

    def load(self) -> dict[str, dict[str, int]]:
        """
        Return the use of each partition now.

        Returns
        -------
        dict
            Per partition: ``idle_cores``, ``total_cores`` (of the nodes that exist
            now: on HAL8 nodes are created on demand) and ``pending`` (jobs waiting
            in its queue).
        """
        found: dict[str, dict[str, int]] = {}
        for line in self.run('sinfo -h -o "%P|%C"', check=False).splitlines():
            fields = line.strip().split("|")
            if len(fields) != 2 or fields[1].count("/") != 3:
                continue
            _, idle, _, total = (int(x) for x in fields[1].split("/"))
            entry = found.setdefault(
                fields[0].rstrip("*"), {"idle_cores": 0, "total_cores": 0, "pending": 0}
            )
            entry["idle_cores"] += idle
            entry["total_cores"] += total
        for line in self.run("squeue -h -t PD -o %P", check=False).splitlines():
            for name in line.strip().split(","):
                if name:
                    found.setdefault(
                        name, {"idle_cores": 0, "total_cores": 0, "pending": 0}
                    )["pending"] += 1
        return found

    def queue(self, all_users: bool = False) -> str:
        """Return the queue, of this user or of all users."""
        fmt = "%.10i %.10P %.30j %.10u %.10T %.12M %.12l %.5D %R"
        user = "" if all_users else f"-u {self.config.user} "
        return self.run(f"squeue {user}-o '{fmt}'")

    def info(self) -> str:
        """Return a summary of the partitions."""
        return self.run("sinfo -s")
