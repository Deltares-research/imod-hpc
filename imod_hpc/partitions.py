"""
Slurm partitions and the choice of a partition for a job.

The partitions are read from ``sinfo`` when a job is submitted (see
:meth:`imod_hpc.Cluster.partitions`). :data:`DELTARES` is the fallback, and fills in
partitions whose nodes are created on demand (``sinfo`` reports 0 cores for them,
such as "test"). It lists the virtual CPU partitions of the Deltares compute
facility (HAL8) as ``sinfo`` reported them on 2026-12-18; the wiki ("Compute
nodes", 2026-05-29) gives the same cores, but 8 GB for 1vcpu, which ``sinfo``
confirms (7.9 GB), not the 32 GB of the message of 2024-07-11. A
``[partitions]`` table in the settings replaces this list, for example for another
cluster::

    [partitions.small]
    cores = 8
    memory_gb = 64
    max_days = 7
"""

import math
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Partition:
    """
    A Slurm partition whose nodes have a fixed size.

    Parameters
    ----------
    name : str
    cores : int
        Cores per node.
    memory_gb : float
        Memory per node.
    max_days : float
        Time limit of a job.
    """

    name: str
    cores: int
    memory_gb: float
    max_days: float


@dataclass(frozen=True)
class Placement:
    """
    Where a job runs: partition, number of nodes and number of MPI tasks.
    """

    partition: str
    nodes: int
    ntasks: int


DELTARES = [
    Partition("1vcpu", 1, 7.9, 32),
    Partition("4vcpu", 4, 32.1, 32),
    Partition("16vcpu", 16, 128.9, 32),
    Partition("24vcpu", 24, 193.4, 24),
    Partition("44vcpu", 44, 354.7, 24),
    Partition("60vcpu", 60, 483.6, 24),
]
TEST = Partition("test", 4, 32, 30 / (24 * 60))

# Deltares advice for MPI jobs: up to 44 cores on a single 44vcpu node, more on
# several 44vcpu nodes (wiki FAQ "How do I optimize resource selection for my MPI
# jobs?").
MULTI_NODE = "44vcpu"


def partitions_from_config(data: dict[str, Any]) -> list[Partition]:
    """
    Return the partitions of the ``[partitions]`` settings, or :data:`DELTARES`.
    """
    table = data.get("partitions")
    if not table:
        return DELTARES
    return [
        Partition(
            name,
            int(value["cores"]),
            float(value["memory_gb"]),
            float(value.get("max_days", math.inf)),
        )
        for name, value in table.items()
    ]


def parse_sinfo(text: str, fallback: list[Partition] | None = None) -> list[Partition]:
    """
    Read partitions from ``sinfo -h -o "%P|%c|%m|%l"``.

    A partition listed on several lines (nodes of different sizes) gets its smallest
    node. A partition without nodes (created on demand) takes cores and memory from
    ``fallback`` if it is listed there, and is left out otherwise.

    Returns
    -------
    list of Partition
    """
    known = {
        p.name: p for p in (fallback if fallback is not None else DELTARES + [TEST])
    }
    found: dict[str, Partition] = {}
    for line in text.splitlines():
        fields = line.strip().split("|")
        if len(fields) < 4:
            continue
        name = fields[0].rstrip("*")
        cores = int(fields[1].rstrip("+") or 0)
        memory_gb = float(fields[2].rstrip("+") or 0) / 1000.0
        limit = fields[3]
        max_days = (
            math.inf if limit in ("infinite", "UNLIMITED") else time_in_days(limit)
        )
        if cores == 0:
            if name not in known:
                continue
            cores, memory_gb = known[name].cores, known[name].memory_gb
        partition = Partition(name, cores, memory_gb, max_days)
        if name in found:
            old = found[name]
            partition = Partition(
                name, min(old.cores, cores), min(old.memory_gb, memory_gb), max_days
            )
        found[name] = partition
    return list(found.values())


def check_time(placement: Placement, time: str, partitions: list[Partition]) -> None:
    """
    Raise ValueError if ``time`` exceeds the time limit of the partition.

    Slurm accepts such a job, but leaves it pending forever.
    """
    known = {p.name: p for p in partitions}
    partition = known.get(placement.partition)
    if partition is not None and time_in_days(time) > partition.max_days + 1e-9:
        raise ValueError(
            f"time {time} exceeds the limit of partition {partition.name} "
            f"({partition.max_days:g} days)"
        )


def time_in_days(time: str) -> float:
    """
    Convert a Slurm time (``d-hh:mm:ss``, ``hh:mm:ss``, ``mm:ss`` or minutes) to days.
    """
    # Slurm formats: minutes, minutes:seconds, hours:minutes:seconds, days-hours,
    # days-hours:minutes and days-hours:minutes:seconds.
    days = 0.0
    parts = [float(x) for x in time.split("-", 1)[-1].split(":")]
    if "-" in time:
        days = float(time.split("-", 1)[0])
        parts = parts + [0.0] * (3 - len(parts))
    elif len(parts) == 1:
        parts = [0.0, parts[0], 0.0]
    elif len(parts) == 2:
        parts = [0.0] + parts
    hours, minutes, seconds = parts
    return days + (hours * 3600.0 + minutes * 60.0 + seconds) / 86400.0


def format_time(hours: float) -> str:
    """
    Return a Slurm time (``d-hh:mm:ss``) of at least ``hours``, rounded up.

    Below a day to whole quarters of an hour, above a day to whole hours.
    """
    step = 0.25 if hours < 24 else 1.0
    hours = max(step, math.ceil(hours / step - 1e-9) * step)
    minutes = round(hours * 60)
    days, minutes = divmod(minutes, 24 * 60)
    return f"{days}-{minutes // 60:02d}:{minutes % 60:02d}:00"


def choose(
    ntasks: int,
    memory_gb: float = 0.0,
    partitions: list[Partition] | None = None,
    multi_node: str = MULTI_NODE,
) -> Placement:
    """
    Choose the smallest partition whose node has enough cores and memory.

    If no single node is large enough, the job gets several nodes of the
    ``multi_node`` partition.

    Parameters
    ----------
    ntasks : int
        Number of MPI tasks, one core each.
    memory_gb : float, optional
        Memory the job needs.
    partitions : list of Partition, optional
        Defaults to :data:`DELTARES`.
    multi_node : str, optional
        Partition for jobs larger than a node.

    Returns
    -------
    Placement
    """
    candidates = sorted(partitions or DELTARES, key=lambda p: (p.cores, p.memory_gb))
    for partition in candidates:
        if partition.cores >= ntasks and partition.memory_gb >= memory_gb:
            return Placement(partition.name, 1, ntasks)
    big = next((p for p in candidates if p.name == multi_node), candidates[-1])
    nodes = math.ceil(ntasks / big.cores)
    if memory_gb:
        nodes = max(nodes, math.ceil(memory_gb / big.memory_gb))
    return Placement(big.name, nodes, ntasks)


def place(
    ntasks: int,
    partition: str = "auto",
    memory_gb: float = 0.0,
    partitions: list[Partition] | None = None,
) -> Placement:
    """
    Return the placement of a job on a named partition, or "auto" for :func:`choose`.
    """
    if partition == "auto":
        return choose(ntasks, memory_gb, partitions)
    known = {p.name: p for p in (partitions or DELTARES) + [TEST]}
    if partitions and partition not in known:
        raise ValueError(
            f"Partition {partition!r} does not exist; available: {', '.join(sorted(known))}"
        )
    nodes = math.ceil(ntasks / known[partition].cores) if partition in known else 1
    return Placement(partition, max(1, nodes), ntasks)
