"""
Run Python scripts on a compute node, for example to build a model there.

Building a large iMOD Python model (regridding, reading big NetCDF files,
``simulation.write``) uses dask, which uses every core and much memory. A node of
the cluster has far more of both than a workstation (HAL8: up to 60 cores and
480 GB), and it reads and writes the shared drive directly.

The script runs in the pixi environment of its project, installed on the cluster
from the project's ``pixi.lock``: the same package versions as on the
workstation. The cluster installs the environment outside the project folder
(``[python] environments``), so that it does not mix with the workstation's
environment in ``.pixi/``. The first job installs it, which takes some minutes
for a large environment; later jobs reuse it.
"""

import dataclasses
import shlex
import tomllib
from pathlib import Path
from typing import Any

from imod_hpc import exchange, jobscript
from imod_hpc.cluster import Cluster
from imod_hpc.config import Config
from imod_hpc.jobs import (
    JOB_DIRECTORY,
    Job,
    _cluster,
    _placement,
    _remote,
    submit_script,
)
from imod_hpc.paths import _mounted

PLATFORM = "linux-64"  # the platform of the cluster


def _is_pixi_manifest(path: Path) -> bool:
    if path.name == "pixi.toml":
        return path.is_file()
    if path.name == "pyproject.toml" and path.is_file():
        data = tomllib.loads(path.read_text(encoding="utf-8-sig"))
        return "pixi" in data.get("tool", {})
    return False


def find_manifest(start: str | Path, stop: str | Path | None = None) -> Path:
    """
    Return the pixi manifest (pixi.toml, or pyproject.toml with ``[tool.pixi]``)
    of the project a file or folder belongs to.

    Parameters
    ----------
    start : str or Path
        A file or folder in the project.
    stop : str or Path, optional
        The highest folder to look in, for example the top of the shared drive.

    Raises
    ------
    FileNotFoundError
        If no folder from ``start`` upwards has a pixi manifest.
    """
    start = Path(start).absolute()
    folder = start if start.is_dir() else start.parent
    top = Path(stop).absolute() if stop is not None else None
    for candidate in [folder, *folder.parents]:
        for name in ("pixi.toml", "pyproject.toml"):
            if _is_pixi_manifest(candidate / name):
                return candidate / name
        if top is not None and candidate == top:
            break
    raise FileNotFoundError(
        f"No pixi project found for {start}: imod-hpc runs Python jobs in the pixi "
        "environment of the project (pixi.toml or pyproject.toml with [tool.pixi]). "
        "Give the project with project=..."
    )


def _platforms(manifest: Path) -> list[str]:
    data = tomllib.loads(manifest.read_text(encoding="utf-8-sig"))
    if manifest.name == "pyproject.toml":
        data = data.get("tool", {}).get("pixi", {})
    table = data.get("workspace") or data.get("project") or {}
    return list(table.get("platforms", []))


def check_project(manifest: str | Path) -> None:
    """
    Check that a pixi project can be installed on the cluster.

    The cluster installs the environment from ``pixi.lock`` as it is (``--frozen``:
    a job never changes the lock file of the project), so the project must
    include the Linux platform and the lock file must be up to date.

    Raises
    ------
    ValueError
        If the Linux platform is missing from the manifest or the lock file.
    """
    manifest = Path(manifest)
    fix = (
        f"Add it on your workstation, in the project folder: "
        f"pixi workspace platform add {PLATFORM}  (this also updates pixi.lock)"
    )
    if PLATFORM not in _platforms(manifest):
        raise ValueError(
            f"{manifest} does not list the platform {PLATFORM} of the cluster. {fix}"
        )
    lock = manifest.parent / "pixi.lock"
    if not lock.is_file():
        raise ValueError(
            f"No pixi.lock next to {manifest}: run 'pixi lock' (or 'pixi install') "
            "on your workstation first."
        )
    if f"{PLATFORM}:" not in lock.read_text(errors="replace"):
        raise ValueError(f"{lock} has no packages for {PLATFORM}. {fix}")


def _mount_root(path: Path, mounts: dict[str, str]) -> Path | None:
    """The top folder of the mount a path is in."""
    text = path.as_posix().lower() + "/"
    for local in sorted(mounts, key=len, reverse=True):
        prefix = local.replace("\\", "/").rstrip("/") + "/"
        if text.startswith(prefix.lower()):
            return Path(prefix)
    return None


def _argument(value: Any, mounts: dict[str, str]) -> str:
    """A script argument; a path on the shared drive becomes its cluster path."""
    text = str(value)
    found = _mounted(text, mounts) if ":" in text or text.startswith("//") else None
    return found if found is not None else text


def python_commands(
    manifest: str,
    script: str,
    args: list[str],
    settings: dict[str, Any],
    environment: str | None = None,
) -> list[str]:
    """
    Return the shell lines that run a Python script in a pixi environment.

    The environment is activated with ``pixi shell-hook``, after which the folders
    of ``mf6`` and ``mpirun`` of the loaded modules go in front of the PATH again:
    an environment with the conda-forge ``modflow6`` package would otherwise
    shadow the MODFLOW 6 of the cluster, which is built for parallel runs.

    Parameters
    ----------
    manifest : str
        The pixi manifest, as a cluster path.
    script : str
        The script, as a cluster path.
    args : list of str
        Arguments of the script.
    settings : dict
        The "python" section of the settings.
    environment : str, optional
        The pixi environment; defaults to the default environment.

    Returns
    -------
    list of str
    """
    pixi = settings.get("pixi", "pixi")
    envs = settings.get("environments", "$HOME/.imod-hpc/envs")
    hook = [pixi, "shell-hook", "--frozen", "--manifest-path", manifest]
    if environment:
        hook += ["--environment", environment]
    run = ["python", script, *args]
    return [
        # dask and other thread pools: the cores of the job, not of the node
        "export IMOD_HPC_CORES=${SLURM_CPUS_PER_TASK:-1}",
        "export DASK_NUM_WORKERS=$IMOD_HPC_CORES",
        "export PIXI_NO_PROGRESS=true",
        # A pixi settings file for this job only: install the environment outside
        # the project, which is shared with the workstation.
        'imodhpc_pixi_config="${TMPDIR:-/tmp}/imodhpc-pixi-$SLURM_JOB_ID.toml"',
        f'printf \'detached-environments = "%s"\\n\' "{envs}" > "$imodhpc_pixi_config"',
        'export PIXI_CONFIG_FILE="$imodhpc_pixi_config"',
        'echo "imod-hpc: python job with $IMOD_HPC_CORES cores"',
        # The tools of the modules, before the environment hides them.
        'imodhpc_tools=""',
        "for tool in mf6 mpirun; do",
        '  found=$(command -v "$tool") && imodhpc_tools="$imodhpc_tools$(dirname "$found"):"',
        "done",
        f"imodhpc_hook=$({' '.join(shlex.quote(part) for part in hook)}) || {{",
        '  echo "imod-hpc: could not activate the pixi environment"; exit 1; }',
        # The activation scripts of the environment (e.g. hwloc's bash completion)
        # may read unset variables: allow that while they run.
        "case $- in *u*) imodhpc_nounset=1; set +u;; *) imodhpc_nounset=0;; esac",
        'eval "$imodhpc_hook"',
        'if [ "$imodhpc_nounset" = 1 ]; then set -u; fi',
        'export PATH="$imodhpc_tools$PATH"',
        'command -v mf6 >/dev/null && echo "imod-hpc: mf6 is $(command -v mf6)"',
        " ".join(shlex.quote(part) for part in run),
        "status=$?",
        'rm -f "$imodhpc_pixi_config"',
        'echo "imod-hpc: python exited with $status, $(date)"',
        "exit $status",
    ]


def submit_python(
    script: str | Path,
    *args: Any,
    project: str | Path | None = None,
    environment: str | None = None,
    cores: int | None = None,
    folder: str | Path | None = None,
    name: str | None = None,
    cluster: Cluster | Config | None = None,
    after: Job | str | list[Job | str] | None = None,
    check: bool = True,
    **settings: Any,
) -> Job:
    """
    Run a Python script on a compute node, in the pixi environment of its project.

    Use it to build a large model on the cluster: the script reads its input from
    and writes the simulation to the shared drive. Chain the MODFLOW 6 run after
    it with :func:`imod_hpc.submit` and ``after=``.

    Parameters
    ----------
    script : str or Path
        The script, on the shared drive.
    *args
        Arguments of the script. Paths on the shared drive (``P:/...``) are
        passed as their cluster paths (``/p/...``). Inside the script, use
        :func:`imod_hpc.path` for paths written in the script itself.
    project : str or Path, optional
        The pixi project (its folder or manifest); defaults to the project the
        script belongs to. It must be on the shared drive and list the platform
        linux-64, see :func:`check_project`.
    environment : str, optional
        The pixi environment; defaults to the default environment.
    cores : int, optional
        Cores of the job, on one node; defaults to ``[python] cores``. Dask uses
        them all: the job sets ``DASK_NUM_WORKERS``, and ``IMOD_HPC_CORES`` for
        the script's own use.
    folder : str or Path, optional
        Folder the script runs in; defaults to the project folder. The job
        script and log are in its ``.imod-hpc`` folder.
    name : str, optional
        Job name; defaults to ``imodhpc_<script name>``.
    cluster : Cluster or Config, optional
    after : Job, str or list, optional
        Start after these jobs succeeded, see :func:`imod_hpc.submit_script`.
    check : bool, optional
        Check the script first (:func:`imod_hpc.check_script`) and print what may
        fail on the cluster. The job is submitted anyway: the check reads the
        script and can be wrong.
    **settings
        Job settings: time, memory_gb, partition, account, ... Give a time:
        ``time="auto"`` estimates MODFLOW 6 runs only.

    Returns
    -------
    Job

    Examples
    --------
    Build on a 44-core node, then run the simulation it writes on 16 cores::

        build = imod_hpc.submit_python(
            "P:/project/src/build.py", "P:/project/run1",
            cores=44, time="0-03:00:00",
        )
        run = imod_hpc.submit(
            "P:/project/run1", after=build, ntasks=16, time="1-00:00:00"
        )
        run.wait()
    """
    runner = _cluster(cluster, settings)
    if exchange.kind(runner) == "ssh":
        raise NotImplementedError(
            f"Python jobs need the shared drive: profile {runner.config.profile} has "
            '[paths] exchange = "ssh". Build on this machine and submit the '
            "simulation, or use a profile with the shared drive."
        )
    mounts = runner.config.paths["mounts"]
    script = Path(script).absolute()
    if not script.is_file():
        raise FileNotFoundError(f"Script not found: {script}")
    if project is None:
        manifest = find_manifest(script, _mount_root(script, mounts))
    else:
        project = Path(project).absolute()
        manifest = (
            project
            if project.is_file()
            else find_manifest(project, _mount_root(project, mounts))
        )
    check_project(manifest)
    remote: dict[str, Any] = {
        "script": _remote(script, runner),
        "manifest": _remote(manifest.absolute(), runner),
    }
    for what, value in remote.items():
        if value is None:
            raise ValueError(
                f"The {what} ({script if what == 'script' else manifest}) is not on a "
                f"drive the cluster can see ({', '.join(mounts)}): put the project there."
            )
    workdir = Path(folder).absolute() if folder is not None else manifest.parent
    if check:
        from imod_hpc.scriptcheck import INFO, check_script

        report = check_script(script, manifest, workdir, mounts)
        for finding in report.findings:
            if finding.level != INFO:
                print(f"imod-hpc: script check: {finding}", flush=True)
    if _remote(workdir, runner) is None:
        raise ValueError(
            f"The folder {workdir} is not on a drive the cluster can see "
            f"({', '.join(mounts)})."
        )
    python = runner.config.python
    cores = cores or int(python.get("cores", 1))
    placement = _placement(runner, cores)
    if placement.nodes > 1:
        raise ValueError(
            f"{cores} cores do not fit on one node of partition {placement.partition}: "
            "a Python job runs on one node. Use fewer cores or a larger partition."
        )
    job = runner.config.job
    name = name or job.get("job_name") or f"imodhpc_{script.stem}"
    log_name = f"{JOB_DIRECTORY}/{jobscript.safe_name(name)}-%j.out"
    commands = python_commands(
        str(remote["manifest"]),
        str(remote["script"]),
        [_argument(arg, mounts) for arg in args],
        python,
        environment,
    )
    placement = dataclasses.replace(placement, nodes=1, ntasks=1)
    text = jobscript.render(
        name,
        placement,
        job["time"],
        log_name,
        job,
        commands,
        cores,
        list(python.get("modules", [])),
    )
    return submit_script(
        text, workdir, name, cluster=runner, after=after, stage=False, log_name=log_name
    )
