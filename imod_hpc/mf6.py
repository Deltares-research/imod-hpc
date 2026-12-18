"""
Inspect a written MODFLOW 6 simulation.
"""

import re
from pathlib import Path
from typing import Any


def directory_of(simulation: Any, written: bool = True) -> Path:
    """
    Return the folder of a written MODFLOW 6 simulation.

    Parameters
    ----------
    simulation : str, Path, imod.mf6.Modflow6Simulation or flopy.mf6.MFSimulation
        The folder with mfsim.nam, or a simulation object that has been written:
        iMOD Python (``directory``) or FloPy (``sim_path``).
    written : bool, optional
        Require mfsim.nam in the folder. False for a simulation that a job
        submitted before it will write.

    Returns
    -------
    Path
    """
    if isinstance(simulation, (str, Path)):
        directory = Path(simulation)
    elif getattr(simulation, "directory", None) is not None:  # iMOD Python
        directory = Path(simulation.directory)
    elif getattr(simulation, "sim_path", None) is not None:  # FloPy
        directory = Path(simulation.sim_path)
    else:
        raise TypeError(
            "Give the folder of a written MODFLOW 6 simulation, or an iMOD Python or "
            f"FloPy simulation that has been written, not {type(simulation).__name__}. "
            "An iMOD Python simulation needs simulation.write(directory) first."
        )
    if written and not (directory / "mfsim.nam").is_file():
        raise FileNotFoundError(
            f"No mfsim.nam in {directory}: write the simulation before submitting it."
        )
    return directory


def models(directory: str | Path) -> list[tuple[str, str]]:
    """
    Return the (type, name) of the models in mfsim.nam.
    """
    text = (Path(directory) / "mfsim.nam").read_text(errors="replace")
    block = re.search(
        r"^\s*begin\s+models\s*$(.*?)^\s*end\s+models",
        text,
        re.IGNORECASE | re.MULTILINE | re.DOTALL,
    )
    found = []
    for line in (block.group(1) if block else "").splitlines():
        line = line.split("#")[0].strip()
        if line:
            parts = line.split()
            found.append((parts[0].lower(), parts[-1]))
    return found


def n_processes(directory: str | Path) -> int:
    """
    Return the number of MPI processes for a simulation.

    A simulation split with :meth:`imod.mf6.Modflow6Simulation.split` has one flow
    model, with its transport models, per partition: one process per flow model.
    An unsplit simulation runs in serial.
    """
    flow_models = [m for m in models(directory) if m[0].startswith("gwf")]
    return max(1, len(flow_models))
