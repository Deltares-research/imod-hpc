"""
Render Slurm job scripts.
"""

import re
from typing import Any

from imod_hpc.partitions import Placement


def safe_name(name: str) -> str:
    """Return a name usable as Slurm job name and file name."""
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name)[:60] or "job"


def _header(
    name: str,
    placement: Placement,
    time: str,
    log: str,
    job: dict[str, Any],
    cpus_per_task: int,
) -> list[str]:
    lines = [
        "#!/bin/bash",
        f"#SBATCH --job-name={safe_name(name)}",
        f"#SBATCH --partition={placement.partition}",
        f"#SBATCH --nodes={placement.nodes}",
        f"#SBATCH --ntasks={placement.ntasks}",
        f"#SBATCH --cpus-per-task={cpus_per_task}",
        f"#SBATCH --time={time}",
        f"#SBATCH --output={log}",
    ]
    options = {
        "account": "--account",
        "qos": "--qos",
        "mail_user": "--mail-user",
        "mail_type": "--mail-type",
    }
    for key, option in options.items():
        if job.get(key):
            lines.append(f"#SBATCH {option}={job[key]}")
    lines += [f"#SBATCH {arg}" for arg in job.get("sbatch_extra", [])]
    return lines


# Bash function that loads the newest module matching a pattern, on the compute
# node: its module tree may differ from the login node's.
_LOAD_MATCHING = r"""imodhpc_load() {
  local pattern="$1" found=""
  found=$(module -t avail 2>&1 | sed -e 's/(.*)$//' | while read -r name; do
    [[ "$name" == $pattern ]] && echo "$name"; done | sort -V | tail -n 1)
  if [ -z "$found" ]; then
    echo "imod-hpc: no module matches '$pattern'. Available:"
    module -t avail 2>&1 | grep -i "${pattern%%/*}" || module -t avail 2>&1
    exit 2
  fi
  module load "$found" || exit 2
  echo "imod-hpc: loaded module $found"
}"""


def module_lines(modules: list[str]) -> list[str]:
    """
    Return the shell lines that load the modules.

    A name with ``*`` or ``?`` is a pattern: the newest matching module is loaded,
    and its name is written to the log. Other names are loaded as they are. The job
    stops if a module cannot be loaded.
    """
    lines = []
    if any(_is_pattern(m) for m in modules):
        lines.append(_LOAD_MATCHING)
    for module in modules:
        if _is_pattern(module):
            lines.append(f"imodhpc_load '{module}'")
        else:
            lines.append(
                f"module load {module} || {{ echo 'imod-hpc: cannot load module {module}'; exit 2; }}"
            )
    return lines


def _is_pattern(name: str) -> bool:
    return "*" in name or "?" in name


def mf6_commands(
    mf6: str, ntasks: int, mpi_launcher: str = "mpirun -np {ntasks}"
) -> list[str]:
    """
    Return the shell lines that run MODFLOW 6.

    The job fails unless mfsim.lst reports a normal termination. With more than one
    task MODFLOW 6 runs in parallel (``mf6 -p``), started by ``mpi_launcher``.
    """
    if ntasks > 1:
        run = f"{mpi_launcher.format(ntasks=ntasks)} {mf6} -p"
    else:
        run = mf6
    return [
        run,
        "status=$?",
        # A parallel run writes one listing per process: mfsim.p0.lst, mfsim.p1.lst, ...
        "listings=$(ls mfsim.lst mfsim.p*.lst 2>/dev/null)",
        "normal=0",
        "for listing in $listings; do",
        '  grep -q "Normal termination" "$listing" || normal=1',
        "done",
        'if [ -z "$listings" ] || [ $normal -ne 0 ]; then',
        '  echo "imod-hpc: MODFLOW 6 did not terminate normally (exit code $status)"',
        "  exit $(( status == 0 ? 1 : status ))",
        "fi",
        'echo "imod-hpc: normal termination, $(date)"',
    ]


def render(
    name: str,
    placement: Placement,
    time: str,
    log: str,
    job: dict[str, Any],
    commands: list[str],
    cpus_per_task: int = 1,
    modules: list[str] | None = None,
) -> str:
    """
    Render a job script.

    Parameters
    ----------
    name : str
        Job name.
    placement : Placement
        Partition, nodes and tasks.
    time : str
        Slurm time limit.
    log : str
        Log file name; ``%j`` is replaced by the job id.
    job : dict
        The "job" section of the settings: account, qos, mail, sbatch_extra,
        setup and modules.
    commands : list of str
        Shell lines to run.
    cpus_per_task : int, optional
    modules : list of str, optional
        Modules to load; defaults to the modules in ``job``.

    Returns
    -------
    str
        The script, with LF line endings.
    """
    lines = _header(name, placement, time, log, job, cpus_per_task)
    lines += [
        "",
        "set -uo pipefail",
        'echo "imod-hpc: job $SLURM_JOB_ID on $(hostname) in $(pwd), $(date)"',
    ]
    load = job.get("modules", []) if modules is None else modules
    lines += module_lines(load)
    lines += list(job.get("setup", []))
    lines += commands
    return "\n".join(lines) + "\n"
