"""
Health check: does imod-hpc still fit the cluster?

Run ``imod-hpc check`` after maintenance or when jobs start failing. It checks the
settings, the login, Slurm and its partitions, the modules, the shared drive and,
with ``--submit``, a real parallel MODFLOW 6 run in a small job.
"""

import uuid
import warnings
from dataclasses import dataclass
from pathlib import Path

from imod_hpc import jobscript
from imod_hpc.cluster import Cluster, SlurmError
from imod_hpc.partitions import DELTARES, check_time, place

PASS, WARN, FAIL, SKIP = "PASS", "WARN", "FAIL", "SKIP"


@dataclass
class Result:
    """Outcome of one check: status PASS, WARN, FAIL or SKIP, and a description."""

    name: str
    status: str
    detail: str = ""

    def __str__(self) -> str:
        lines = self.detail.splitlines() or [""]
        text = f"[{self.status}] {self.name}: {lines[0]}"
        return "\n".join([text] + [f"       {line}" for line in lines[1:]])


def _settings(cluster: Cluster) -> Result:
    config = cluster.config
    sources = ", ".join(config.sources) or "none, built-in defaults"
    return Result(
        "settings",
        PASS,
        f"profile {config.profile}, host {config.cluster['host']}, user {config.user}\n"
        f"files: {sources}",
    )


def _login(cluster: Cluster) -> Result:
    try:
        out = cluster.run("hostname; cat /etc/redhat-release 2>/dev/null || uname -sr")
    except (SlurmError, OSError) as error:
        return Result(
            "login",
            FAIL,
            f"{error}\nCan you log in with: ssh {cluster.config.user}@{cluster.config.cluster['host']} ?",
        )
    return Result("login", PASS, " / ".join(out.split("\n")[:2]).strip(" /"))


def _slurm(cluster: Cluster) -> list[Result]:
    results = []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        partitions = cluster.partitions(refresh=True)
    if caught:
        results.append(Result("partitions", WARN, str(caught[0].message)))
    else:
        auto = ", ".join(p.name for p in cluster.auto_partitions())
        results.append(
            Result(
                "partitions",
                PASS,
                f"{len(partitions)} found; auto choice from: {auto}",
            )
        )
        known = {p.name: p for p in partitions}
        changed = []
        for expected in DELTARES:
            found = known.get(expected.name)
            if found is None:
                changed.append(f"{expected.name} is gone")
            elif (found.cores, round(found.memory_gb)) != (
                expected.cores,
                round(expected.memory_gb),
            ):
                changed.append(
                    f"{expected.name}: {found.cores} cores / {found.memory_gb:.0f} GB "
                    f"(built-in table: {expected.cores} / {expected.memory_gb:.0f})"
                )
        if changed and cluster.config.profile in ("hal8", "hal9"):
            results.append(
                Result("partitions vs built-in table", WARN, "\n".join(changed))
            )

    job = cluster.config.job
    try:
        candidates = (
            cluster.auto_partitions() if job["partition"] == "auto" else partitions
        )
        placement = place(1, job["partition"], job.get("memory_gb") or 0, candidates)
        check_time(placement, job["time"], partitions)
        results.append(
            Result(
                "job settings",
                PASS,
                f"partition {job['partition']}, time {job['time']}",
            )
        )
    except ValueError as error:
        results.append(Result("job settings", FAIL, str(error)))
    return results


def _modules(cluster: Cluster) -> Result:
    job = cluster.config.job
    script = "\n".join(
        jobscript.module_lines(job["modules"]) + [f"command -v {job['mf6']}"]
    )
    try:
        out = cluster.run(script, check=False)
    except (SlurmError, OSError) as error:
        return Result("modules", WARN, str(error))
    lines = [line for line in out.splitlines() if line.startswith(("imod-hpc", "/"))]
    found_mf6 = any(
        line.rstrip().endswith("/" + job["mf6"].split("/")[-1]) for line in lines
    )
    status = PASS if found_mf6 else WARN
    note = (
        ""
        if found_mf6
        else "\nOn the login node; compute nodes may differ: confirm with --submit."
    )
    return Result("modules (login node)", status, "\n".join(lines) + note)


def _pixi(cluster: Cluster) -> Result:
    pixi = cluster.config.python.get("pixi", "pixi")
    try:
        out = cluster.run(f"{pixi} --version", check=False).strip()
    except (SlurmError, OSError) as error:
        return Result("pixi (python jobs)", WARN, str(error))
    if not out.lower().startswith("pixi"):
        return Result(
            "pixi (python jobs)",
            WARN,
            f"'{pixi} --version' gave: {out or 'nothing'}\nPython jobs "
            "(submit_python) need pixi on the cluster: set [python] pixi.",
        )
    return Result("pixi (python jobs)", PASS, out)


def _shared_drive(cluster: Cluster, folder: Path | None) -> Result:
    if cluster.executor == "local":
        return Result("shared drive", SKIP, "running on the cluster itself")
    if folder is None:
        staging = cluster.config.paths.get("staging")
        folder = Path(staging) if staging else None
    if folder is None:
        return Result(
            "shared drive",
            SKIP,
            "give a folder (--dir) or set [paths] staging to test it",
        )
    from imod_hpc.jobs import _remote

    remote = _remote(folder, cluster)
    if remote is None:
        return Result("shared drive", FAIL, f"{folder} is not inside a mount")
    token = uuid.uuid4().hex
    local_file = folder / f".imod-hpc-check-{token}"
    back_file = folder / f".imod-hpc-check-{token}-back"
    try:
        folder.mkdir(parents=True, exist_ok=True)
        local_file.write_text(token)
        out = cluster.run(
            f"cat '{remote}/{local_file.name}' && echo -n {token} > '{remote}/{back_file.name}'",
            check=False,
        )
        seen_there = token in out
        seen_here = back_file.is_file() and back_file.read_text() == token
    except (SlurmError, OSError) as error:
        return Result("shared drive", FAIL, str(error))
    finally:
        for f in (local_file, back_file):
            f.unlink(missing_ok=True)
    if seen_there and seen_here:
        return Result("shared drive", PASS, f"{folder} = {remote}, both ways")
    return Result(
        "shared drive",
        FAIL,
        f"{folder} = {remote}? cluster sees our file: {seen_there}, we see the cluster's: {seen_here}",
    )


def _submit(cluster: Cluster, folder: Path | None, partition: str) -> Result:
    if folder is None:
        staging = cluster.config.paths.get("staging")
        folder = Path(staging) if staging else None
    if folder is None:
        return Result("test job", SKIP, "give a folder (--dir) or set [paths] staging")
    try:
        from imod_hpc import testmodel
    except ImportError:
        return Result("test job", SKIP, "needs iMOD Python")
    from imod_hpc.jobs import JobFailed, remove_tree, submit

    run_dir = folder / f"imod-hpc-check-{uuid.uuid4().hex[:8]}"
    try:
        testmodel.split(testmodel.box(), 2).write(run_dir)
        job = submit(
            run_dir,
            cluster=cluster,
            partition=partition,
            time="0-00:15:00",
            name="imodhpc_check",
        )
        job.wait(poll_seconds=10, verbose=False)
        loaded = [
            line for line in job.log(None).splitlines() if "loaded module" in line
        ]
        return Result(
            "test job",
            PASS,
            f"job {job.id}: parallel MODFLOW 6 (2 processes) terminated normally"
            + ("\n" + "\n".join(loaded) if loaded else ""),
        )
    except JobFailed as error:
        return Result("test job", FAIL, str(error))
    except (SlurmError, OSError, ValueError) as error:
        return Result("test job", FAIL, str(error))
    finally:
        remove_tree(run_dir)


def check(
    cluster: Cluster | None = None,
    folder: str | Path | None = None,
    submit: bool = False,
    partition: str = "test",
) -> list[Result]:
    """
    Check whether imod-hpc can use the cluster.

    Parameters
    ----------
    cluster : Cluster, optional
    folder : str or Path, optional
        Folder on the shared drive for the shared-drive check and the test job;
        defaults to ``[paths] staging``.
    submit : bool, optional
        Also run a small parallel MODFLOW 6 job (a few CPU seconds; waiting for a
        node may take minutes).
    partition : str, optional
        Partition of the test job.

    Returns
    -------
    list of Result
    """
    cluster = cluster if cluster is not None else Cluster()
    folder_path = Path(folder) if folder is not None else None
    results = [_settings(cluster), _login(cluster)]
    if results[-1].status == FAIL:
        return results
    results += _slurm(cluster)
    results.append(_modules(cluster))
    results.append(_pixi(cluster))
    results.append(_shared_drive(cluster, folder_path))
    if submit:
        results.append(_submit(cluster, folder_path, partition))
    return results
