"""
Tests on a real Slurm cluster. Skipped unless ``IMOD_HPC_TEST_DIR`` is set to a folder
on a drive the cluster can see, for example::

    set IMOD_HPC_TEST_DIR=P:/<your-project>/imod-hpc-test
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


def _ssh_config(**settings):
    """The same cluster as if it had no shared drive: files sent over ssh."""
    return imod_hpc.load_config(
        paths__exchange="ssh",
        paths__remote_work="$HOME/imod-hpc-test",
        **{**SETTINGS, **settings},
    )


@pytest.fixture
def ssh_project(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A project on this machine (C:), out of the cluster's sight."""
    project = tmp_path_factory.mktemp("ssh_project")
    (project / "pixi.toml").write_text("[workspace]\n")
    return project


def test_ssh_equals_serial(jobs, ssh_project):
    simulation = make_simulation()
    simulation.write(ssh_project / "models" / "ssh")
    job = imod_hpc.submit(simulation, cluster=_ssh_config())
    assert job.exchange == "ssh"
    assert str(job.remote_dir).endswith(f"/imod-hpc-test/{ssh_project.name}/models/ssh")
    job.wait()
    assert job.ok and job.fetched
    folder = Path(simulation.directory)
    assert "Normal termination" in (folder / "mfsim.lst").read_text()
    assert (folder / job.log_file).is_file()
    head, conc = results(simulation)
    head_ref, conc_ref = results(jobs["serial"][0])
    np.testing.assert_array_equal(head, head_ref)
    np.testing.assert_array_equal(conc, conc_ref)
    # the folder on the cluster is removed; the record knows the job
    gone = job.cluster.run(f"test -d {job.remote_dir} && echo there || echo gone")
    assert gone.strip() == "gone"
    found = imod_hpc.Job.from_id(job.id, job.cluster)
    assert found.fetched and found.local_dir == folder.absolute()


def test_ssh_timeout_resubmit(ssh_project):
    # As test_timeout_resubmit, sent over ssh: the new job script is sent too.
    simulation = make_simulation("slow", nlay=10, nrow=200, ncol=300, nper=10)
    simulation.write(ssh_project / "timeout", binary=True, validate=False)
    job = imod_hpc.submit(simulation, cluster=_ssh_config(time="0-00:01:00"))
    job.wait()
    assert job.ok and job.fetched
    assert [state for _, state, _ in job.history] == ["TIMEOUT"]
    assert (Path(simulation.directory) / "slow.hds").is_file() or any(
        Path(simulation.directory).rglob("*.hds")
    )


BUILD_PIXI = """[workspace]
name = "imodhpc-build-test"
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[dependencies]
python = "3.12.*"
flopy = "*"
modflow6 = "*"  # without MPI: must not hide the cluster's mf6
"""

BUILD_SCRIPT = """import os
import shutil
import sys
from pathlib import Path

import flopy

print("build mf6:", shutil.which("mf6"))

folder = Path(sys.argv[1])
print("build:", os.environ["IMOD_HPC_CORES"], os.environ["DASK_NUM_WORKERS"], folder)
simulation = flopy.mf6.MFSimulation(sim_name="tiny", sim_ws=str(folder))
flopy.mf6.ModflowTdis(simulation)
flopy.mf6.ModflowIms(simulation)
gwf = flopy.mf6.ModflowGwf(simulation, modelname="tiny")
flopy.mf6.ModflowGwfdis(gwf, nlay=1, nrow=3, ncol=3, top=0.0, botm=-10.0)
flopy.mf6.ModflowGwfnpf(gwf, k=10.0)
flopy.mf6.ModflowGwfic(gwf, strt=0.0)
flopy.mf6.ModflowGwfchd(gwf, stress_period_data=[[(0, 0, 0), 1.0], [(0, 2, 2), 0.0]])
flopy.mf6.ModflowGwfoc(gwf, head_filerecord="tiny.hds", saverecord=[("HEAD", "ALL")])
simulation.write_simulation(silent=True)
"""


def test_build_then_run(root):
    """Build a model in a Python job (pixi environment of a project), then run it."""
    import subprocess

    if shutil.which("pixi") is None:
        pytest.skip("needs pixi on this machine to lock the test project")
    project = root / "build_project"
    project.mkdir()
    (project / "pixi.toml").write_text(BUILD_PIXI)
    (project / "build.py").write_text(BUILD_SCRIPT)
    subprocess.run(["pixi", "lock"], cwd=project, check=True)
    run_folder = root / "built"
    # With the MODFLOW module loaded, as a script that also runs MODFLOW needs.
    build = imod_hpc.submit_python(
        project / "build.py",
        run_folder,
        cores=2,
        python__modules=["modflow/6.*"],
        **{**SETTINGS, "time": "0-00:25:00"},
    )
    run = imod_hpc.submit(run_folder, after=build, ntasks=1, **SETTINGS)
    run.wait()
    assert build.ok
    log = build.log(None).replace("\\", "/")
    assert "build: 2 2 /p" in log
    mf6 = next(line for line in log.splitlines() if line.startswith("build mf6:"))
    assert ".imod-hpc/envs" not in mf6, mf6  # the module's, not the environment's
    assert (run_folder / "tiny.hds").is_file()
    # The cluster installs the environment outside the project.
    assert not (project / ".pixi" / "envs").exists()
