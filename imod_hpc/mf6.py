"""
Inspect a written MODFLOW 6 simulation.
"""

import re
from pathlib import Path
from typing import Any


def directory_of(simulation: Any) -> Path:
    """
    Return the folder of a written simulation.

    Parameters
    ----------
    simulation : imod.mf6.Modflow6Simulation, str or Path
        A simulation that has been written, or its folder.

    Returns
    -------
    Path
    """
    if isinstance(simulation, (str, Path)):
        return Path(simulation)
    directory = getattr(simulation, "directory", None)
    if directory is None:
        raise RuntimeError(
            "The simulation has not been written yet: call simulation.write(directory) first."
        )
    return Path(directory)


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
