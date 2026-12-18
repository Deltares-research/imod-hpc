"""
Estimate the run time of a MODFLOW 6 simulation, and advise on the number of cores.

A job on the cluster is killed when its time (``--time``) runs out, so the time
must be long enough; a much too long time makes the job wait longer for a node.
:func:`estimate` gives a run time and a time to ask for; :func:`advise` compares
numbers of cores: run time, the time to ask for, core hours and the queue now.

The run time is the work (active cells times time steps, summed over the flow and
transport models) divided by a throughput. The throughput comes from a finished
run of a similar model (``reference``: the best basis, for example the previous
slice of a sequence or a short trial run) or, without one, from a benchmark on
HAL8 (:data:`THROUGHPUT`). The number of solver iterations per time step differs
a lot between models, so an estimate without a reference is rough: it gets a
larger safety factor.
"""

import math
import re
import struct
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from imod_hpc import mf6
from imod_hpc.partitions import DELTARES, choose, format_time, time_in_days

# Calibration from the benchmark on HAL8, 2026-12-18 (docs/time.rst, "The
# benchmark"): box model of flow and chloride transport (TVD), SolutionPresetComplex,
# module modflow/6.8.2, 150,000 to 4.8 million grid cells, 1 to 16 processes.
# Serial throughput: cell time steps per second for a model of a million active
# cells (flow and transport cells counted separately). Larger models need more
# solver iterations per time step: throughput ~ cells ** -SIZE_EXPONENT. Measured
# 0.11 with SolutionPresetComplex and 0.31 with SolutionPresetModerate.
THROUGHPUT = 110_000.0
SIZE_EXPONENT = 0.2
# Parallel efficiency (speedup / processes): 0.33 to 0.61 from 2 to 16 processes,
# without a trend in the number of processes. The time per solver iteration scales
# almost perfectly; the parallel solver (PETSc) needs 1 to 4 times the iterations
# of the serial one (IMS).
EFFICIENCY_PARALLEL = 0.4
# The benchmark had at least 75,000 cells per process; imod-hpc does not advise
# fewer than this.
MIN_CELLS_PER_PROCESS = 50_000
# Peak memory (Slurm MaxRSS) per active cell, serial and parallel, and per process.
MEMORY_PER_CELL_GB = 1.65e-6
MEMORY_PER_CELL_PARALLEL_GB = 2.8e-6
MEMORY_PER_PROCESS_GB = 0.05
# Safety factors on the estimated run time (choices of imod-hpc, checked against the
# benchmark: scaling a 16-process run up 4 times in size underestimated by 1.8).
# Without a reference run:
SAFETY_DEFAULT = 3.0
# With one of the same size and kind (serial / parallel) ...
SAFETY_REFERENCE = 1.5
# ... times (larger / smaller cells) ** this ...
SAFETY_SIZE_EXPONENT = 0.4
# ... and times this when one is serial and the other parallel.
SAFETY_SERIAL_PARALLEL = 1.5
# Never ask for less than this (hours): a node takes minutes to start, and the job
# writes and checks its output after the run.
MINIMUM_HOURS = 0.5


@dataclass(frozen=True)
class ModelSize:
    """
    The size of a written MODFLOW 6 simulation.

    Parameters
    ----------
    flow_cells : int
        Active cells of the flow models (summed over the partitions of a split
        simulation).
    transport_cells : int
        Active cells of the transport (GWT, GWE) models.
    timesteps : int
        Time steps of the simulation.
    processes : int
        MPI processes it runs with: one per flow model.
    exact : bool
        False if the active cells of some model could not be read: then all its
        cells are counted.
    """

    flow_cells: int
    transport_cells: int
    timesteps: int
    processes: int
    exact: bool = True

    @property
    def cells(self) -> int:
        """Active cells of all models."""
        return self.flow_cells + self.transport_cells

    @property
    def work(self) -> float:
        """Cell time steps: active cells times time steps."""
        return float(self.cells) * self.timesteps


def _blocks(text: str, name: str) -> list[str]:
    pattern = rf"^\s*begin\s+{name}\b[^\n]*$(.*?)^\s*end\s+{name}\b"
    return re.findall(pattern, text, re.IGNORECASE | re.MULTILINE | re.DOTALL)


def _lines(block: str) -> list[str]:
    found = []
    for line in block.splitlines():
        line = re.split(r"[#!]", line, maxsplit=1)[0].strip()
        if line:
            found.append(line)
    return found


def _read(path: Path) -> str:
    return path.read_text(errors="replace")


def _file(directory: Path, name: str) -> Path:
    return directory / name.strip("'\"")


def period_steps(directory: str | Path) -> list[int]:
    """
    Return the number of time steps of each stress period (the TDIS file).
    """
    directory = Path(directory)
    simulation = _read(directory / "mfsim.nam")
    timing = _lines("".join(_blocks(simulation, "timing")))
    tdis = next(line.split()[1] for line in timing if line.lower().startswith("tdis"))
    text = _read(_file(directory, tdis))
    lines = _lines("".join(_blocks(text, "perioddata")))
    if lines and lines[0].lower().startswith("open/close"):
        lines = _lines(_read(_file(directory, lines[0].split()[1])))
    return [int(float(line.split()[1])) for line in lines]


def timesteps(directory: str | Path) -> int:
    """
    Return the number of time steps of a written simulation.
    """
    return sum(period_steps(directory))


_SOLVING = re.compile(r"Solving:\s+Stress period:\s+(\d+)\s+Time step:\s+(\d+)")


def progress(log: str, directory: str | Path) -> float:
    """
    Return the fraction of the time steps a run completed, from its log.

    MODFLOW 6 prints "Solving: Stress period: p Time step: s" when it starts a
    time step; the steps before the last one printed are complete.

    Parameters
    ----------
    log : str
        Text of the job log (MODFLOW's screen output).
    directory : str or Path
        Folder of the simulation, for the number of time steps.

    Returns
    -------
    float
        0 if no time step was completed.
    """
    found = _SOLVING.findall(log)
    if not found:
        return 0.0
    steps = period_steps(directory)
    period, step = (int(x) for x in found[-1])
    done = sum(steps[: period - 1]) + step - 1
    return max(0.0, min(1.0, done / max(1, sum(steps))))


def _binary_values(path: Path) -> list[int] | None:
    # MODFLOW 6 binary array input: records of a header (kstp, kper, pertim,
    # totim, text, ncol, nrow, ilay) and ncol * nrow int32 values.
    data = path.read_bytes()
    values: list[int] = []
    offset = 0
    while offset + 52 <= len(data):
        ncol, nrow = struct.unpack_from("<ii", data, offset + 40)
        offset += 52
        n = ncol * nrow
        if n <= 0 or offset + 4 * n > len(data):
            return None
        values.extend(struct.unpack_from(f"<{n}i", data, offset))
        offset += 4 * n
    return values


def _array(tokens: list[str], directory: Path, n: int) -> tuple[int, list[str]] | None:
    """
    Count the positive values of one array entry; return the count and the rest.
    """
    kind = tokens[0].lower()
    if kind == "constant":
        return (n if float(tokens[1]) > 0 else 0), tokens[2:]
    if kind == "internal":
        rest = tokens[1:]
        while rest and rest[0].lower() in ("factor", "iprn"):
            rest = rest[2:]
        values = [float(v) for v in rest[:n]]
        if len(values) < n:
            return None
        return sum(v > 0 for v in values), rest[n:]
    if kind == "open/close":
        path = _file(directory, tokens[1])
        rest = tokens[2:]
        binary = False
        while rest and rest[0].lower() in ("factor", "iprn", "(binary)", "binary"):
            if rest[0].lower() in ("(binary)", "binary"):
                binary, rest = True, rest[1:]
            else:
                rest = rest[2:]
        if binary:
            found = _binary_values(path)
            if found is None or len(found) < n:
                return None
            return sum(v > 0 for v in found[:n]), rest
        values = [float(v) for v in _read(path).split()[:n]]
        if len(values) < n:
            return None
        return sum(v > 0 for v in values), rest
    return None


def _active(griddata: str, directory: Path, nlay: int, n: int) -> int | None:
    lines = _lines(griddata)
    start = next(
        (i for i, line in enumerate(lines) if line.split()[0].lower() == "idomain"),
        None,
    )
    if start is None:
        return n  # no idomain: all cells active
    layered = "layered" in lines[start].lower().split()
    tokens = " ".join(lines[start + 1 :]).split()
    entries, size = (nlay, n // nlay) if layered else (1, n)
    total = 0
    for _ in range(entries):
        if not tokens:
            return None
        result = _array(tokens, directory, size)
        if result is None:
            return None
        count, tokens = result
        total += count
    return total


def _cells(directory: Path, namefile: str) -> tuple[int, bool]:
    """
    Return the active cells of a model and whether that number is exact.
    """
    name = _read(_file(directory, namefile))
    packages = _lines("".join(_blocks(name, "packages")))
    dis = next(line.split() for line in packages if line.lower().startswith("dis"))
    text = _read(_file(directory, dis[1]))
    dims = {
        line.split()[0].lower(): int(line.split()[1])
        for line in _lines("".join(_blocks(text, "dimensions")))
        if len(line.split()) > 1
    }
    nlay = dims.get("nlay", 1)
    if "nodes" in dims:
        n = dims["nodes"]
    elif "ncpl" in dims:
        n = nlay * dims["ncpl"]
    else:
        n = nlay * dims["nrow"] * dims["ncol"]
    try:
        active = _active("".join(_blocks(text, "griddata")), directory, nlay, n)
    except (OSError, ValueError, IndexError, struct.error):
        active = None
    return (n, False) if active is None else (active, True)


def model_size(simulation: Any) -> ModelSize:
    """
    Read the size of a written MODFLOW 6 simulation.

    Parameters
    ----------
    simulation : str, Path, imod.mf6.Modflow6Simulation or flopy.mf6.MFSimulation
        A written simulation, or its folder.

    Returns
    -------
    ModelSize
    """
    directory = mf6.directory_of(simulation)
    simulation_text = _read(directory / "mfsim.nam")
    flow = transport = 0
    exact = True
    for line in _lines("".join(_blocks(simulation_text, "models"))):
        kind, namefile = line.split()[0].lower(), line.split()[1]
        if not kind.startswith(("gwf", "gwt", "gwe")):
            continue
        cells, known = _cells(directory, namefile)
        exact = exact and known
        if kind.startswith("gwf"):
            flow += cells
        else:
            transport += cells
    return ModelSize(
        flow, transport, timesteps(directory), mf6.n_processes(directory), exact
    )


@dataclass(frozen=True)
class Run:
    """
    A finished run: its size, processes and run time, read from its listing files.
    """

    directory: Path
    size: ModelSize
    seconds: float
    memory_gb: float | None = None
    normal: bool = True


_UNITS = {"days": 86400.0, "hours": 3600.0, "minutes": 60.0, "seconds": 1.0}


def _elapsed(text: str) -> float | None:
    match = re.search(r"elapsed run time:(.*)", text, re.IGNORECASE)
    if match is None:
        return None
    seconds = 0.0
    for value, unit in re.findall(
        r"([\d.]+)\s*(days|hours|minutes|seconds)", match.group(1), re.IGNORECASE
    ):
        seconds += float(value) * _UNITS[unit.lower()]
    return seconds


def _memory_gb(text: str) -> float | None:
    # MEMORY MANAGER TOTAL STORAGE BY DATA TYPE, IN MEGABYTES (or KILOBYTES, ...)
    match = re.search(
        r"total storage by data type, in (\w+)(.*?)^\s*total\s+([\d.eE+-]+)",
        text,
        re.IGNORECASE | re.MULTILINE | re.DOTALL,
    )
    if match is None:
        return None
    scale = {"bytes": 1e-9, "kilobytes": 1e-6, "megabytes": 1e-3, "gigabytes": 1.0}
    return float(match.group(3)) * scale.get(match.group(1).lower(), math.nan)


def finished_run(directory: str | Path) -> Run:
    """
    Read the size and run time of a finished run from its folder.

    The run time is the "Elapsed run time" of ``mfsim.lst`` (of ``mfsim.p0.lst``
    for a parallel run): the time MODFLOW ran, not the wait for a node. The memory
    is the total of the MODFLOW memory manager of all processes.

    Parameters
    ----------
    directory : str or Path
        Folder of a finished run of a similar model.

    Returns
    -------
    Run
    """
    directory = mf6.directory_of(directory)
    listings = sorted(directory.glob("mfsim.p*.lst")) or [directory / "mfsim.lst"]
    seconds: float | None = None
    memory = 0.0
    normal = True
    for listing in listings:
        if not listing.is_file():
            raise FileNotFoundError(
                f"No listing file {listing}: the run has not finished"
            )
        text = _read(listing)
        normal = normal and "normal termination" in text.lower()
        elapsed = _elapsed(text)
        if elapsed is not None:
            seconds = max(seconds or 0.0, elapsed)
        found = _memory_gb(text)
        if found is not None and not math.isnan(memory):
            memory += found
        else:
            memory = math.nan
    if seconds is None:
        raise ValueError(
            f"No elapsed run time in {listings[0]}: the run did not finish"
        )
    return Run(
        directory,
        model_size(directory),
        seconds,
        None if math.isnan(memory) else memory,
        normal,
    )


def efficiency(ntasks: int, cells: int = 0) -> float:
    """
    Return the parallel efficiency of a run: its speedup over a serial run,
    divided by the number of processes.

    1 for a serial run, :data:`EFFICIENCY_PARALLEL` for a parallel one (see the
    benchmark in the documentation: the parallel solver needs more iterations,
    by a factor that does not follow the number of processes).
    """
    return 1.0 if ntasks <= 1 else EFFICIENCY_PARALLEL


def speedup(ntasks: int, cells: int) -> float:
    """Return how many times faster ``ntasks`` processes are than one."""
    return ntasks * efficiency(ntasks, cells)


@dataclass(frozen=True)
class Estimate:
    """
    The estimated run time of a simulation.

    Parameters
    ----------
    size : ModelSize
    ntasks : int
        MPI processes.
    hours : float
        Estimated run time.
    safety : float
        Factor between the run time and the time to ask for.
    basis : str
        What the estimate is based on.
    memory_gb : float or None
        Estimated memory of the whole job.
    """

    size: ModelSize
    ntasks: int
    hours: float
    safety: float
    basis: str
    memory_gb: float | None = None

    @property
    def time(self) -> str:
        """The time to ask for: the run time times the safety factor, rounded up."""
        return format_time(max(self.hours * self.safety, MINIMUM_HOURS))

    def __str__(self) -> str:
        memory = f", memory about {self.memory_gb:.1f} GB" if self.memory_gb else ""
        return (
            f"{self.size.cells:,} active cells x {self.size.timesteps} time steps, "
            f"{self.ntasks} process(es): run time about {_hours(self.hours)}"
            f"{memory}; ask for {self.time} (x{self.safety:g}). Based on {self.basis}."
        )


def _hours(hours: float) -> str:
    if hours < 1 / 60:
        return "<1 min"
    if hours < 1:
        return f"{hours * 60:.0f} min"
    if hours < 48:
        return f"{hours:.1f} h"
    return f"{hours / 24:.1f} days"


@dataclass(frozen=True)
class _Basis:
    rate: float  # serial cell time steps per second ...
    cells: float  # ... of a model of this many active cells
    processes: int  # of the reference run; 0 without one
    text: str


def _basis(reference: Any | None) -> _Basis:
    if reference is None:
        return _Basis(
            THROUGHPUT, 1e6, 0, "the HAL8 benchmark (no reference run: rough)"
        )
    run = reference if isinstance(reference, Run) else finished_run(reference)
    if not run.normal:
        raise ValueError(f"The reference run in {run.directory} did not end normally")
    rate = run.size.work / (run.seconds * speedup(run.size.processes, run.size.cells))
    return _Basis(
        rate, run.size.cells, run.size.processes, f"the run in {run.directory}"
    )


def _safety(basis: _Basis, size: ModelSize, ntasks: int) -> float:
    """
    Return the safety factor: larger the further the estimate is from its basis.
    """
    if basis.processes == 0:
        return SAFETY_DEFAULT
    ratio = max(size.cells, basis.cells) / max(1.0, min(size.cells, basis.cells))
    safety = SAFETY_REFERENCE * ratio**SAFETY_SIZE_EXPONENT
    if (basis.processes > 1) != (ntasks > 1):
        safety *= SAFETY_SERIAL_PARALLEL
    return safety


def _hours_for(basis: _Basis, size: ModelSize, ntasks: int) -> float:
    # Larger models need more solver iterations per time step: the serial
    # throughput falls with the number of cells (SIZE_EXPONENT).
    rate = basis.rate * (size.cells / basis.cells) ** -SIZE_EXPONENT
    return size.work / (rate * speedup(ntasks, size.cells)) / 3600.0


def memory_gb(cells: int, ntasks: int = 1) -> float:
    """
    Return the estimated peak memory of a run (GB), from the benchmark.
    """
    if ntasks <= 1:
        return MEMORY_PER_CELL_GB * cells
    return MEMORY_PER_CELL_PARALLEL_GB * cells + MEMORY_PER_PROCESS_GB * ntasks


def estimate(
    simulation: Any,
    ntasks: int | None = None,
    reference: Any | None = None,
) -> Estimate:
    """
    Estimate the run time of a written simulation, and the time to ask for.

    Parameters
    ----------
    simulation : str, Path, imod.mf6.Modflow6Simulation or flopy.mf6.MFSimulation
        A written simulation, or its folder.
    ntasks : int, optional
        MPI processes; defaults to one per flow model (as :func:`imod_hpc.submit`).
    reference : str, Path or Run, optional
        The folder of a finished run of a similar model: the same kind of model
        and solver settings, for example the previous slice of a sequence, or the
        same model with fewer stress periods. Without one the estimate is rough.

    Returns
    -------
    Estimate

    Examples
    --------
    >>> print(imod_hpc.estimate("P:/project/runs/slice_12", reference="P:/project/runs/slice_11"))
    """
    size = model_size(simulation)
    n = ntasks or size.processes
    basis = _basis(reference)
    return Estimate(
        size,
        n,
        _hours_for(basis, size, n),
        _safety(basis, size, n),
        basis.text,
        memory_gb(size.cells, n),
    )


@dataclass(frozen=True)
class Option:
    """
    One choice of the number of cores, see :func:`advise`.

    Parameters
    ----------
    ntasks : int
        Cores (MPI processes).
    partition : str
    nodes : int
    hours : float
        Estimated run time.
    time : str
        Time to ask for.
    core_hours : float
        Cores times run time: what counts for fair share.
    efficiency : float
        Speedup over a serial run divided by the cores.
    memory_gb : float
        Estimated peak memory of the job.
    safety : float
        Safety factor between ``hours`` and ``time``.
    idle_cores, pending : int or None
        Idle cores and waiting jobs in the partition now.
    notes : tuple of str
    """

    ntasks: int
    partition: str
    nodes: int
    hours: float
    time: str
    core_hours: float
    efficiency: float
    memory_gb: float
    safety: float = 1.0
    idle_cores: int | None = None
    pending: int | None = None
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Advice:
    """
    Run time, time to ask for, cost and queue for several numbers of cores, and
    the recommended choice. ``print(advice)`` shows them as a table.
    """

    estimate: Estimate
    options: list[Option]
    recommended: Option | None
    target_hours: float
    reasons: list[str] = field(default_factory=list)

    def __str__(self) -> str:
        size = self.estimate.size
        lines = [
            f"{size.cells:,} active cells x {size.timesteps} time steps; "
            f"based on {self.estimate.basis}."
            + (
                ""
                if size.exact
                else " Inactive cells could not be read: counted as active."
            ),
            "",
            f"{'cores':>5}  {'partition':<12} {'run time':>9}  {'ask for':>10}  "
            f"{'core h':>7}  {'memory':>7}  {'idle/queued':>11}  notes",
        ]
        for o in self.options:
            queue = f"{o.idle_cores}/{o.pending}" if o.idle_cores is not None else "-"
            mark = "*" if o is self.recommended else " "
            partition = o.partition + (f" x{o.nodes}" if o.nodes > 1 else "")
            lines.append(
                f"{o.ntasks:>4}{mark}  {partition:<12} {_hours(o.hours):>9}  "
                f"{o.time:>10}  {o.core_hours:>7.1f}  {o.memory_gb:>5.1f} GB  "
                f"{queue:>11}  {'; '.join(o.notes)}"
            )
        lines.append("")
        lines += self.reasons
        return "\n".join(lines)


CANDIDATES = (1, 2, 4, 8, 16, 24, 44, 60, 88)


def advise(
    simulation: Any,
    reference: Any | None = None,
    *,
    target_hours: float = 24.0,
    max_cores: int = 44,
    cluster: Any | None = None,
    queue: bool = True,
    candidates: tuple[int, ...] = CANDIDATES,
) -> Advice:
    """
    Compare numbers of cores for a simulation: run time, time to ask for, core
    hours, memory and the queue now; recommend one.

    The trade-off: more cores shorten the run, but a parallel run costs more core
    hours than a serial one (the parallel solver needs more iterations), which
    counts against your priority in the queue (fair share). A larger job also needs
    a larger node, and these can wait much longer before they start, above all
    jobs over several nodes. Every node needs minutes to start.

    The recommendation is the fewest cores whose time to ask for fits in
    ``target_hours``: a serial run if it fits, as it is the cheapest and starts
    soonest. If nothing fits, the most cores up to ``max_cores``.

    Parameters
    ----------
    simulation : str, Path, imod.mf6.Modflow6Simulation or flopy.mf6.MFSimulation
        A written simulation, split or not: the advice is for the model as a whole.
        Split it into the advised number of partitions before submitting.
    reference : str, Path or Run, optional
        A finished run of a similar model, see :func:`estimate`.
    target_hours : float, optional
        The run time you want at most, once started. Defaults to a day.
    max_cores : int, optional
        Recommend at most this many cores. The default, 44, is one node: the HAL8
        wiki advises against jobs over several nodes when the cluster is busy
        ("Before you start !").
    cluster : Cluster or Config, optional
        For the partitions and the queue; defaults to the settings.
    queue : bool, optional
        Read the idle cores and queued jobs per partition now (``sinfo``,
        ``squeue``).
    candidates : tuple of int, optional
        Numbers of cores to compare.

    Returns
    -------
    Advice
    """
    from imod_hpc.cluster import Cluster
    from imod_hpc.config import Config, load_config

    size = model_size(simulation)
    basis = _basis(reference)
    serial = estimate(simulation, 1, reference)
    runner: Cluster | None = None
    if isinstance(cluster, Cluster):
        runner = cluster
    elif queue or cluster is not None:
        runner = Cluster(cluster if isinstance(cluster, Config) else load_config())
    partitions = DELTARES
    load: dict[str, dict[str, int]] = {}
    if runner is not None:
        try:
            partitions = runner.auto_partitions()
            if queue:
                load = runner.load()
        except Exception as error:  # the advice works without the cluster
            warnings.warn(f"Could not read the cluster: {error}", stacklevel=2)
    limits = {p.name: p.max_days * 24.0 for p in partitions}
    options = []
    for n in candidates:
        if n > 1 and size.cells / n < MIN_CELLS_PER_PROCESS:
            continue
        hours = _hours_for(basis, size, n)
        memory = memory_gb(size.cells, n)
        placement = choose(n, memory, partitions)
        safety = _safety(basis, size, n)
        asked = max(hours * safety, MINIMUM_HOURS)
        limit = limits.get(placement.partition, math.inf)
        notes = []
        if asked > limit:
            notes.append(f"over the {limit / 24:g}-day limit: split in time")
        if n > 1 and hours >= serial.hours:
            notes.append("not faster than serial")
        if placement.nodes > 1:
            notes.append("several nodes: long waits when busy")
        elif placement.partition in ("44vcpu", "60vcpu"):
            notes.append("large node: long waits when busy")
        if hours < 0.2:
            notes.append("short: bundle runs")
        cores = {p.name: p.cores for p in partitions}.get(placement.partition, n)
        if placement.nodes == 1 and n < cores / 2:
            notes.append(f"node chosen for memory: {cores - n} cores idle")
        used = load.get(placement.partition)
        options.append(
            Option(
                n,
                placement.partition,
                placement.nodes,
                hours,
                format_time(min(asked, limit)),
                hours * n,
                efficiency(n),
                memory,
                safety,
                used["idle_cores"] if used else None,
                used["pending"] if used else None,
                tuple(notes),
            )
        )
    usable = [
        o
        for o in options
        if o.ntasks <= max_cores
        and time_in_days(o.time) * 24.0 >= o.hours * o.safety - 1e-9
        and (o.ntasks == 1 or o.hours < serial.hours)
    ]
    meeting = [o for o in usable if time_in_days(o.time) * 24.0 <= target_hours]
    reasons = []
    recommended: Option | None
    if meeting:
        recommended = meeting[0]
        reasons.append(
            f"Recommended (*): the fewest cores whose time to ask for fits in "
            f"{target_hours:g} hours. Fewer cores cost fewer core hours and start "
            "sooner; more cores finish sooner once started."
        )
    elif usable:
        recommended = max(usable, key=lambda o: o.ntasks)
        reasons.append(
            f"Nothing fits in {target_hours:g} hours with up to {max_cores} cores. "
            f"Recommended (*): {recommended.ntasks} cores. Consider splitting the run "
            "in time (imod_hpc.chain), or a larger max_cores."
        )
    else:
        recommended = None
        reasons.append("No option runs within the time limits of the partitions.")
    if recommended and recommended.ntasks != size.processes:
        if recommended.ntasks == 1:
            reasons.append(
                f"The simulation is split into {size.processes} partitions: write it "
                "unsplit to run serially."
            )
        else:
            reasons.append(
                f"Split the simulation into {recommended.ntasks} partitions to follow "
                "the advice (see the user guide, 'Parallel runs')."
            )
    if load:
        reasons.append(
            "idle/queued: idle cores and waiting jobs in the partition now. Nodes are "
            "created on demand, so 0 idle cores does not by itself mean a long wait."
        )
    reasons.append(
        "Times to ask for include a safety factor: "
        + (
            f"{SAFETY_DEFAULT:g} without a reference run (give one for a better "
            "estimate)."
            if reference is None
            else f"{SAFETY_REFERENCE:g} for a reference of the same size and kind, "
            "more when it is smaller or larger, or serial instead of parallel."
        )
    )
    return Advice(serial, options, recommended, target_hours, reasons)
