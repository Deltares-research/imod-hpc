import struct
from pathlib import Path

import pytest

import imod_hpc
from imod_hpc import runtime
from imod_hpc.config import load_config
from imod_hpc.partitions import format_time, time_in_days
from imod_hpc.tests.fakes import FakeCluster, write_simulation

MFSIM = """begin timing
  tdis6 sim.tdis
end timing
begin models
  gwf6 gwf.nam flow
  gwt6 gwt.nam t_cl
end models
"""

TDIS = """begin dimensions
  nper 3
end dimensions
begin perioddata
  365.0 1 1.0
  365.0 4 1.0  # four steps
  365.0 5 1.2
end perioddata
"""


def _model(folder: Path, idomain: str, name: str = "gwf") -> None:
    (folder / f"{name}.nam").write_text(
        f"begin packages\n  dis6 {name}.dis dis\n  npf6 {name}.npf npf\nend packages\n"
    )
    (folder / f"{name}.dis").write_text(
        "begin dimensions\n  nlay 2\n  nrow 3\n  ncol 4\nend dimensions\n"
        f"begin griddata\n  top\n    constant 0.0\n{idomain}end griddata\n"
    )


def _simulation(folder: Path, flow: str, transport: str) -> Path:
    write_simulation(folder, MFSIM)
    (folder / "sim.tdis").write_text(TDIS)
    _model(folder, flow, "gwf")
    _model(folder, transport, "gwt")
    return folder


def _binary(path: Path, values: list[int]) -> None:
    header = struct.pack("<iidd16siii", 0, 0, 0.0, 0.0, b" " * 16, len(values), 1, 1)
    path.write_bytes(header + struct.pack(f"<{len(values)}i", *values))


def test_model_size(tmp_path: Path) -> None:
    internal = "  idomain\n    internal\n" + "    1 1 1 0\n" * 3 + "    -1 1 1 1\n" * 3
    layered = "  idomain layered\n    constant 1\n    constant 0\n"
    folder = _simulation(tmp_path, internal, layered)
    size = runtime.model_size(folder)
    assert size.flow_cells == 18  # 9 of layer 1, 9 of layer 2 (-1 is inactive)
    assert size.transport_cells == 12
    assert size.timesteps == 10
    assert size.processes == 1
    assert size.exact
    assert size.work == 30 * 10


def test_model_size_binary(tmp_path: Path) -> None:
    _binary(tmp_path / "idomain.bin", [1] * 20 + [0] * 4)
    flow = "  idomain\n    open/close idomain.bin (binary)\n"
    folder = _simulation(tmp_path, flow, "")
    size = runtime.model_size(folder)
    assert size.flow_cells == 20
    assert size.transport_cells == 24  # no idomain: all cells active


def test_model_size_unreadable(tmp_path: Path) -> None:
    flow = "  idomain\n    open/close missing.bin (binary)\n"
    size = runtime.model_size(_simulation(tmp_path, flow, ""))
    assert size.flow_cells == 24
    assert not size.exact


def test_progress(tmp_path: Path) -> None:
    folder = _simulation(tmp_path, "", "")
    log = (
        "    Solving:  Stress period:     1    Time step:     1\n"
        "    Solving:  Stress period:     2    Time step:     1\n"
        "    Solving:  Stress period:     2    Time step:     2\n"
    )
    assert runtime.progress(log, folder) == pytest.approx(0.2)  # 2 of 10 steps
    assert runtime.progress("no steps yet", folder) == 0.0


def test_finished_run(tmp_path: Path) -> None:
    folder = _simulation(tmp_path, "", "")
    (folder / "mfsim.lst").write_text(
        " MEMORY MANAGER TOTAL STORAGE BY DATA TYPE, IN MEGABYTES\n"
        " Integer          103.2\n Total            307.20484\n"
        " Elapsed run time: 1 Hours, 2 Minutes, 3.5 Seconds\n"
        " Normal termination of simulation.\n"
    )
    run = runtime.finished_run(folder)
    assert run.seconds == pytest.approx(3723.5)
    assert run.memory_gb == pytest.approx(0.30720484)
    assert run.normal


def test_format_time() -> None:
    assert format_time(0.1) == "0-00:15:00"
    assert format_time(1.3) == "0-01:30:00"
    assert format_time(23.9) == "1-00:00:00"
    assert format_time(30.2) == "1-07:00:00"
    assert time_in_days(format_time(50.0)) * 24 == pytest.approx(50.0)


def _timed_out(shared: Path, cluster: FakeCluster) -> imod_hpc.Job:
    folder = _simulation(shared / "timeout", "", "")
    job = imod_hpc.submit(folder, cluster=cluster)
    (folder / job.log_name.replace("%j", job.id)).write_text(
        "    Solving:  Stress period:     1    Time step:     1\n"
        "    Solving:  Stress period:     2    Time step:     4\n"
    )
    return job


def test_longer_time(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    job = _timed_out(shared, cluster)
    assert job.time_limit == "0-02:00:00"
    assert job.progress() == pytest.approx(0.4)
    # 2 hours for 40 %: 5 hours in all, times 1.25
    assert job.longer_time() == "0-06:15:00"


def test_longer_time_beyond_partition(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    job = _timed_out(shared, cluster)
    job.set_time("30-00:00:00")
    with pytest.raises(imod_hpc.JobFailed, match="more than the limit"):
        job.longer_time()


def test_wait_resubmits(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    job = _timed_out(shared, cluster)
    first = job.id
    cluster.states[first] = "TIMEOUT"
    job.wait(poll_seconds=0.01)
    assert job.ok
    assert job.id != first
    assert job.history == [(first, "TIMEOUT", "0-02:00:00")]
    assert job.time_limit == "0-06:15:00"


def test_wait_resubmit_limit(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    cluster.final_state = "TIMEOUT"
    job = _timed_out(shared, cluster)
    with pytest.raises(imod_hpc.JobFailed, match="TIMEOUT"):
        job.wait(poll_seconds=0.01, resubmit=1)
    assert len(job.history) == 1


def test_chain_repaired(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    first = _timed_out(shared, cluster)
    second = imod_hpc.submit(first.local_dir, after=first, cluster=cluster)
    old = first.id
    cluster.states[old] = "TIMEOUT"
    cluster.states[second.id] = "PENDING"
    cluster.reasons[second.id] = "DependencyNeverSatisfied"
    second._repair(resubmit=2)
    assert first.id != old
    assert any(
        c.startswith(f"scontrol update JobId={second.id} Dependency=afterok:{first.id}")
        for c in cluster.commands
    )


def test_wait_gives_up_after_failed_dependency(shared: Path) -> None:
    cluster = FakeCluster(load_config(time="0-02:00:00", partition="4vcpu"))
    first = _timed_out(shared, cluster)
    second = imod_hpc.submit(first.local_dir, after=first, cluster=cluster)
    cluster.states[first.id] = "FAILED"
    cluster.states[second.id] = "PENDING"
    cluster.reasons[second.id] = "DependencyNeverSatisfied"
    with pytest.raises(imod_hpc.JobFailed, match="can never start"):
        second.wait(poll_seconds=0.01)
    assert f"scancel {second.id}" in cluster.commands
    assert second.state() == "CANCELLED"
    second._final_state = None
    cluster.states[second.id] = "PENDING"
    assert second.wait(poll_seconds=0.01, check=False, verbose=False) is second


def test_load() -> None:
    load = FakeCluster().load()
    assert load["16vcpu"] == {"idle_cores": 0, "total_cores": 688, "pending": 2}
    assert load["4vcpu"]["idle_cores"] == 8
    assert load["44vcpu"]["pending"] == 1


def _size(cells: int, processes: int = 1) -> runtime.ModelSize:
    return runtime.ModelSize(cells // 2, cells - cells // 2, 10, processes)


def test_safety() -> None:
    default = runtime._Basis(runtime.THROUGHPUT, 1e6, 0, "")
    serial = runtime._Basis(1e5, 1e6, 1, "")
    parallel = runtime._Basis(1e5, 1e6, 16, "")
    assert runtime._safety(default, _size(10**6), 1) == runtime.SAFETY_DEFAULT
    assert runtime._safety(serial, _size(10**6), 1) == pytest.approx(1.5)
    assert runtime._safety(serial, _size(4 * 10**6), 1) == pytest.approx(1.5 * 4**0.4)
    assert runtime._safety(serial, _size(10**6 // 4), 1) == pytest.approx(1.5 * 4**0.4)
    assert runtime._safety(serial, _size(10**6), 8) == pytest.approx(2.25)
    assert runtime._safety(parallel, _size(10**6), 8) == pytest.approx(1.5)


def _big(folder: Path, nrow: int = 500, ncol: int = 1000) -> Path:
    write_simulation(folder, MFSIM)
    (folder / "sim.tdis").write_text(TDIS)
    for name in ("gwf", "gwt"):
        (folder / f"{name}.nam").write_text(
            f"begin packages\n  dis6 {name}.dis\nend packages\n"
        )
        (folder / f"{name}.dis").write_text(
            f"begin dimensions\n  nlay 2\n  nrow {nrow}\n  ncol {ncol}\nend dimensions\n"
        )
    return folder


def test_estimate_default(tmp_path: Path) -> None:
    folder = _big(tmp_path)  # 2 x 1e6 model cells, 10 steps
    found = runtime.estimate(folder)
    assert found.size.cells == 2_000_000
    assert found.safety == runtime.SAFETY_DEFAULT
    rate = runtime.THROUGHPUT * 2.0**-runtime.SIZE_EXPONENT
    assert found.hours == pytest.approx(2e7 / rate / 3600)
    assert found.memory_gb == pytest.approx(2e6 * runtime.MEMORY_PER_CELL_GB)
    parallel = runtime.estimate(folder, ntasks=8)
    assert parallel.hours == pytest.approx(
        found.hours / (8 * runtime.EFFICIENCY_PARALLEL)
    )
    assert "ask for" in str(found)


def test_estimate_reference(tmp_path: Path) -> None:
    reference = _big(tmp_path / "ref")
    (reference / "mfsim.lst").write_text(
        " Elapsed run time: 10 Minutes, 0.0 Seconds\n Normal termination of simulation.\n"
    )
    found = runtime.estimate(_big(tmp_path / "new"), reference=reference)
    assert found.hours == pytest.approx(10 / 60)
    assert found.safety == pytest.approx(1.5)
    assert found.time == "0-00:30:00"  # at least MINIMUM_HOURS


def test_advise_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from imod_hpc import cluster

    def no_commands(*args: object, **kwargs: object) -> str:
        raise AssertionError("advise ran a cluster command")

    monkeypatch.setattr(cluster.Cluster, "run", no_commands)
    folder = _big(tmp_path, nrow=5000, ncol=4000)  # 80 million model cells
    advice = runtime.advise(folder, queue=False, target_hours=4)
    assert advice.recommended is not None
    assert advice.recommended.ntasks > 1
    assert time_in_days(advice.recommended.time) * 24 <= 4
    fewer = [o for o in advice.options if o.ntasks < advice.recommended.ntasks]
    assert all(
        time_in_days(o.time) * 24 > 4
        or o.ntasks > 1
        and o.hours >= advice.estimate.hours
        for o in fewer
    )
    assert advice.options[0].ntasks == 1
    assert "Recommended" in str(advice)
    small = runtime.advise(_big(tmp_path / "small", 10, 10), queue=False)
    assert small.recommended is not None and small.recommended.ntasks == 1
