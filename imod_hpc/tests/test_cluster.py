"""
Tests on a real Slurm cluster. Skipped unless ``IMOD_HPC_TEST_DIR`` is set to a folder
on a drive the cluster can see, for example::

    set IMOD_HPC_TEST_DIR=P:/11210255-005-wp4chloride/imod-hpc-test
    pixi run pytest imod_hpc/tests/test_cluster.py -v

The jobs run in the ``test`` partition (override with ``IMOD_HPC_TEST_PARTITION``).
The serial run is the reference for the other ways of running the same model.
"""

import os
import shutil
import uuid
from pathlib import Path

import pytest

np = pytest.importorskip("numpy")
xr = pytest.importorskip("xarray")
imod = pytest.importorskip("imod")

import imod_hpc  # noqa: E402
from imod_hpc.testmodel import box as make_simulation  # noqa: E402
from imod_hpc.testmodel import split  # noqa: E402

TEST_DIR = os.environ.get("IMOD_HPC_TEST_DIR")
PARTITION = os.environ.get("IMOD_HPC_TEST_PARTITION", "test")
pytestmark = pytest.mark.skipif(not TEST_DIR, reason="IMOD_HPC_TEST_DIR not set")

SETTINGS = {"partition": PARTITION, "time": "0-00:20:00", "poll_seconds": 10}


def _last(output):
    # A split simulation gives a Dataset (variable "head" or "concentration") with
    # dimensions in another order than an unsplit one.
    if isinstance(output, xr.Dataset):
        output = output[list(output.data_vars)[0]]
    return np.asarray(output.isel(time=-1).transpose("layer", "y", "x").compute())


def results(simulation):
    return _last(simulation.open_head()), _last(simulation.open_concentration())


@pytest.fixture(scope="module")
def root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    assert TEST_DIR is not None
    folder = Path(TEST_DIR) / f"run_{uuid.uuid4().hex[:8]}"
    folder.mkdir(parents=True)
    staging = Path(TEST_DIR) / "staging"
    staging.mkdir(exist_ok=True)
    config = tmp_path_factory.mktemp("config") / "imod-hpc.toml"
    config.write_text(f'[paths]\nstaging = "{staging.as_posix()}"\n')
    os.environ["IMOD_HPC_CONFIG"] = str(config)
    yield folder
    imod_hpc.jobs.remove_tree(folder)


@pytest.fixture(scope="module")
def jobs(root: Path, tmp_path_factory: pytest.TempPathFactory) -> dict:
    """Submit the independent runs at once, then wait for all."""
    serial = make_simulation()
    serial.write(root / "serial")
    parallel = split(make_simulation(), 2)
    parallel.write(root / "parallel")
    local = make_simulation()
    local.write(tmp_path_factory.mktemp("local") / "staged")
    submitted = {
        "serial": (serial, imod_hpc.submit(serial, **SETTINGS)),
        "parallel": (parallel, imod_hpc.submit(parallel, **SETTINGS)),
        "staged": (local, imod_hpc.submit(local, **SETTINGS)),
    }
    for _, job in submitted.values():
        job.wait()
    return submitted


def test_serial(jobs):
    simulation, job = jobs["serial"]
    assert job.ok
    assert (
        "Normal termination" in (Path(simulation.directory) / "mfsim.lst").read_text()
    )


def test_parallel_equals_serial(jobs):
    simulation, job = jobs["parallel"]
    assert job.ok
    assert (
        "#SBATCH --ntasks=2"
        in next((Path(simulation.directory) / ".imod-hpc").glob("*.sh")).read_text()
    )
    head, conc = results(simulation)
    head_ref, conc_ref = results(jobs["serial"][0])
    # The parallel run uses PETSc instead of IMS: results agree within the solver's
    # closure criterion (outer_dvclose 0.01 of SolutionPresetModerate), not exactly.
    np.testing.assert_allclose(head, head_ref, atol=0.01)
    np.testing.assert_allclose(conc, conc_ref, atol=0.05)


def test_staged_equals_serial(jobs):
    simulation, job = jobs["staged"]
    assert job.ok
    assert job.local_dir == Path(simulation.directory).absolute()
    head, conc = results(simulation)
    head_ref, conc_ref = results(jobs["serial"][0])
    np.testing.assert_array_equal(head, head_ref)
    np.testing.assert_array_equal(conc, conc_ref)


def test_run_hook(root, jobs):
    simulation = make_simulation()
    simulation.write(root / "hook")
    with imod_hpc.use_hpc(**SETTINGS):
        simulation.run()
    np.testing.assert_array_equal(results(simulation)[0], results(jobs["serial"][0])[0])


def test_mf6_stand_in(root, jobs, monkeypatch):
    executable = shutil.which("imod-hpc-mf6")
    assert executable is not None
    monkeypatch.setenv("MODFLOW6_EXECUTABLE", executable)
    config = Path(os.environ["IMOD_HPC_CONFIG"])
    config.write_text(
        config.read_text()
        + f'[job]\npartition = "{PARTITION}"\ntime = "0-00:20:00"\n[wait]\npoll_seconds = 10\n'
    )
    simulation = make_simulation()
    simulation.write(root / "stand_in")
    simulation.run()
    np.testing.assert_array_equal(results(simulation)[0], results(jobs["serial"][0])[0])


def test_chain(root, jobs):
    folders = []
    for i in range(2):
        simulation = make_simulation()
        simulation.write(root / f"chain{i}")
        folders.append(simulation)
    chained = imod_hpc.chain(folders, **SETTINGS)
    for job in chained:
        job.wait()
    assert all(job.ok for job in chained)


def test_cancel(root):
    (root / "sleep").mkdir()
    job = imod_hpc.submit_command("sleep 600", root / "sleep", **SETTINGS)
    job.cancel()
    job.wait(poll_seconds=5, check=False)
    assert job.state() == "CANCELLED"


def test_flopy_run_simulation(root, monkeypatch):
    flopy = pytest.importorskip("flopy")
    from imod_hpc.tests.fakes import flopy_simulation

    config = Path(os.environ["IMOD_HPC_CONFIG"])
    if "[job]" not in config.read_text():
        config.write_text(
            config.read_text()
            + f'[job]\npartition = "{PARTITION}"\ntime = "0-00:20:00"\n[wait]\npoll_seconds = 10\n'
        )
    simulation = flopy_simulation(root / "flopy")
    # The same route as exe_name="imod-hpc-mf6" when creating the simulation.
    simulation.exe_name = shutil.which("imod-hpc-mf6")
    success, _ = simulation.run_simulation(silent=True)
    assert success
    head = flopy.utils.HeadFile(str(root / "flopy" / "tiny.hds")).get_data()
    assert head[0, 0, 0] == pytest.approx(1.0)


def test_timeout_resubmit(root):
    # A model of a few minutes with a time limit of one minute: killed, then
    # resubmitted with a time from its progress, and completed.
    simulation = make_simulation("slow", nlay=10, nrow=200, ncol=300, nper=10)
    simulation.write(root / "timeout", binary=True, validate=False)
    job = imod_hpc.submit(simulation, **{**SETTINGS, "time": "0-00:01:00"})
    job.wait()
    assert job.ok
    assert [state for _, state, _ in job.history] == ["TIMEOUT"]
    assert job.history[0][2] == "0-00:01:00"
    assert imod_hpc.partitions.time_in_days(job.time_limit) * 24 * 60 > 1.5
