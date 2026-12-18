import sys
from pathlib import Path

import pytest

import imod_hpc
from imod_hpc import cli, hook, jobs
from imod_hpc.tests.fakes import MFSIM_SERIAL, FakeCluster, write_simulation


def _script(job: jobs.Job) -> str:
    scripts = list((job.local_dir / jobs.JOB_DIRECTORY).glob("*.sh"))
    assert len(scripts) == 1
    return scripts[0].read_text()


def test_submit_on_shared_drive(shared):
    folder = write_simulation(shared / "run1")
    job = imod_hpc.submit(folder, time="0-01:00:00")
    assert job.id == "101"
    assert job.staged_from is None
    assert str(job.remote_dir) == "/share/run1"
    sbatch = next(c for c in job.cluster.commands if c.startswith("sbatch"))
    assert "--chdir=/share/run1" in sbatch
    assert "/share/run1/.imod-hpc/" in sbatch
    text = _script(job)
    assert "#SBATCH --ntasks=2" in text
    assert "#SBATCH --partition=4vcpu" in text
    assert "#SBATCH --time=0-01:00:00" in text
    assert "mpirun -np 2 mf6 -p" in text
    job.wait(verbose=False)
    assert job.ok


def test_submit_staged_and_fetched(shared, tmp_path):
    folder = write_simulation(tmp_path / "local" / "run2", MFSIM_SERIAL)
    job = imod_hpc.submit(folder)
    assert job.staged_from == folder.absolute()
    assert job.local_dir.parent == shared / "staging"
    assert str(job.remote_dir).startswith("/share/staging/run2_")
    # the "cluster" writes a result
    (job.local_dir / "head.hds").write_text("heads")
    staged = job.local_dir
    job.wait(verbose=False)
    assert (folder / "head.hds").read_text() == "heads"
    assert not staged.exists()
    assert job.local_dir == folder.absolute()


def test_not_on_shared_drive_without_staging(shared, tmp_path, monkeypatch):
    folder = write_simulation(tmp_path / "local" / "run3")
    config = imod_hpc.load_config(paths__staging="")
    with pytest.raises(ValueError, match="not on a drive the cluster can see"):
        imod_hpc.submit(folder, cluster=config)


def test_failed_job_raises(shared):
    FakeCluster.final_state = "FAILED"
    job = imod_hpc.submit(write_simulation(shared / "run4"))
    with pytest.raises(jobs.JobFailed):
        job.wait(verbose=False)


def test_chain_dependencies(shared):
    folders = [write_simulation(shared / f"slice{i}") for i in range(3)]
    cluster = FakeCluster()
    chained = imod_hpc.chain(folders, cluster=cluster)
    sbatch = [c for c in cluster.commands if c.startswith("sbatch")]
    assert len(sbatch) == 3
    assert "--dependency" not in sbatch[0]
    assert f"--dependency=afterok:{chained[0].id}" in sbatch[1]
    assert f"--dependency=afterok:{chained[1].id}" in sbatch[2]


def test_dependency_helper():
    assert jobs.dependency("1", "2") == "afterok:1:2"
    assert jobs.dependency(None) is None
    assert jobs.dependency("5", kind="afterany") == "afterany:5"


def test_submit_command(shared):
    (shared / "work").mkdir()
    job = imod_hpc.submit_command(
        "pixi run python run.py", shared / "work", cpus_per_task=8
    )
    text = _script(job)
    assert "#SBATCH --cpus-per-task=8" in text
    assert "#SBATCH --partition=16vcpu" in text
    assert "#SBATCH --ntasks=1" in text
    assert "module load" not in text
    assert "pixi run python run.py" in text


class _Simulation:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.name = "sim"


def test_hook_enable_disable(shared):
    imod_mf6 = pytest.importorskip("imod.mf6")
    original = imod_mf6.Modflow6Simulation.run
    simulation = _Simulation(write_simulation(shared / "hooked"))
    with imod_hpc.use_hpc(time="0-00:10:00"):
        assert hook.is_enabled()
        imod_mf6.Modflow6Simulation.run(simulation)
    assert not hook.is_enabled()
    assert imod_mf6.Modflow6Simulation.run is original
    assert "#SBATCH --time=0-00:10:00" in (
        next((shared / "hooked" / jobs.JOB_DIRECTORY).glob("*.sh")).read_text()
    )


def test_hook_failure_is_runtime_error(shared):
    imod_mf6 = pytest.importorskip("imod.mf6")
    FakeCluster.final_state = "TIMEOUT"
    simulation = _Simulation(write_simulation(shared / "hooked_fail"))
    with imod_hpc.use_hpc():
        with pytest.raises(RuntimeError, match="TIMEOUT"):
            imod_mf6.Modflow6Simulation.run(simulation)


def test_mf6_stand_in(shared, monkeypatch, capsys):
    folder = write_simulation(shared / "standin")
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, "argv", ["imod-hpc-mf6"])
    assert cli.main_mf6() == 0
    FakeCluster.final_state = "FAILED"
    assert cli.main_mf6() == 1


def test_cli_submit(shared, capsys):
    folder = write_simulation(shared / "clirun")
    assert cli.main(["submit", str(folder), "--partition", "44vcpu", "--wait"]) == 0
    assert "Submitted job" in capsys.readouterr().out


def test_auto_uses_discovered_memory(shared):
    # sinfo says 1vcpu has 7.9 GB: a 20 GB serial run needs a larger node
    folder = write_simulation(shared / "memory", MFSIM_SERIAL)
    job = imod_hpc.submit(folder, memory_gb=20)
    assert "#SBATCH --partition=4vcpu" in _script(job)


def test_auto_skips_special_partitions(shared):
    cluster = FakeCluster()
    names = [p.name for p in cluster.auto_partitions()]
    assert "gpu" not in names and "test" not in names and "44vcpu_spot" not in names
    assert "1vcpu" in names


def test_time_beyond_partition_limit(shared):
    folder = write_simulation(shared / "long")
    with pytest.raises(ValueError, match="exceeds the limit"):
        imod_hpc.submit(folder, partition="test", time="0-02:00:00")


def test_health_check_with_fake(shared):
    from imod_hpc.health import FAIL, check

    # the fake cannot share files: leave out the shared-drive check
    results = check(FakeCluster(imod_hpc.load_config(paths__staging="")), folder=None)
    names = [r.name for r in results]
    assert names[:2] == ["settings", "login"]
    assert all(r.status != FAIL for r in results), [str(r) for r in results]


def test_submit_flopy_simulation(shared):
    pytest.importorskip("flopy")
    from imod_hpc.tests.fakes import flopy_simulation

    simulation = flopy_simulation(shared / "flopy")
    job = imod_hpc.submit(simulation)
    assert job.local_dir == (shared / "flopy").absolute()
    text = _script(job)
    assert "#SBATCH --ntasks=1" in text
    assert "\nmf6\n" in text


def test_submit_unwritten_folder(shared):
    (shared / "empty").mkdir()
    with pytest.raises(FileNotFoundError, match="No mfsim.nam"):
        imod_hpc.submit(shared / "empty")


def test_submit_wrong_object(shared):
    with pytest.raises(TypeError, match="written MODFLOW 6 simulation"):
        imod_hpc.submit(object())


def test_mf6_stand_in_flopy_arguments(shared, monkeypatch):
    folder = write_simulation(shared / "standin_flopy")
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, "argv", ["imod-hpc-mf6", "mfsim.nam"])
    assert cli.main_mf6() == 0
    monkeypatch.setattr(sys, "argv", ["imod-hpc-mf6", "-p"])
    assert cli.main_mf6() == 2
