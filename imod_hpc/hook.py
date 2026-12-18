"""
Make :meth:`imod.mf6.Modflow6Simulation.run` run on the cluster.

This is one way of using imod-hpc, for existing scripts that call
``simulation.run()``. The same can be done without code changes by setting the
environment variable ``MODFLOW6_EXECUTABLE`` to ``imod-hpc-mf6`` (see
:mod:`imod_hpc.cli`), or explicitly with :func:`imod_hpc.submit` and
:func:`imod_hpc.run`.
"""

import contextlib
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from imod_hpc.jobs import run

_state: dict[str, Any] = {"original": None, "settings": {}}


def _cluster_run(self: Any, mf6path: str | Path | None = None) -> None:
    if mf6path is not None:
        warnings.warn(
            "imod-hpc is enabled: mf6path is ignored, the cluster's MODFLOW 6 is used "
            "(setting 'mf6' and 'modules').",
            stacklevel=2,
        )
    try:
        run(self, **_state["settings"])
    except Exception as error:
        # Keep the exception type of imod's own run method.
        raise RuntimeError(f"Simulation {self.name}: {error}") from error


def enable(**settings: Any) -> None:
    """
    Run every :meth:`imod.mf6.Modflow6Simulation.run` on the cluster.

    ``run`` then submits the written simulation and waits until the job is done,
    so the rest of the script (``open_head`` and so on) works unchanged.

    Parameters
    ----------
    **settings
        Settings for these runs, see :func:`imod_hpc.submit` (``partition``,
        ``time``, ``ntasks``, ...).

    Examples
    --------
    >>> import imod_hpc
    >>> imod_hpc.enable(time="0-06:00:00")
    >>> simulation.write("P:/project/run1")
    >>> simulation.run()  # runs on the cluster
    >>> imod_hpc.disable()
    """
    from imod.mf6 import Modflow6Simulation

    if _state["original"] is None:
        _state["original"] = Modflow6Simulation.run
    _state["settings"] = dict(settings)
    Modflow6Simulation.run = _cluster_run


def disable() -> None:
    """Restore the original :meth:`imod.mf6.Modflow6Simulation.run`."""
    if _state["original"] is None:
        return
    from imod.mf6 import Modflow6Simulation

    Modflow6Simulation.run = _state["original"]
    _state["original"] = None
    _state["settings"] = {}


def is_enabled() -> bool:
    """Return whether :meth:`imod.mf6.Modflow6Simulation.run` runs on the cluster."""
    return _state["original"] is not None


@contextlib.contextmanager
def use_hpc(**settings: Any) -> Iterator[None]:
    """
    Run :meth:`imod.mf6.Modflow6Simulation.run` on the cluster within a block.

    Examples
    --------
    >>> with imod_hpc.use_hpc(partition="44vcpu"):
    ...     simulation.run()
    """
    previous: tuple[Callable[..., Any] | None, dict[str, Any]] = (
        _state["original"],
        dict(_state["settings"]),
    )
    enable(**settings)
    try:
        yield
    finally:
        if previous[0] is None:
            disable()
        else:
            _state["settings"] = previous[1]
