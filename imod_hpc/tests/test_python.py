from pathlib import Path
from types import SimpleNamespace

import pytest

import imod_hpc
from imod_hpc import cli, health, jobs, paths, pythonjob
from imod_hpc.tests.fakes import FakeCluster

PIXI_TOML = """[workspace]
name = "project"
channels = ["conda-forge"]
platforms = {platforms}

[dependencies]
python = "3.12.*"
"""

LOCK = """version: 6
environments:
  default:
    packages:
      win-64:
      - conda: https://conda.anaconda.org/conda-forge/win-64/python.conda
{linux}"""
LINUX = """      linux-64:
      - conda: https://conda.anaconda.org/conda-forge/linux-64/python.conda
"""


def _project(
    folder: Path, platforms: str = '["win-64", "linux-64"]', linux: bool = True
) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "pixi.toml").write_text(PIXI_TOML.format(platforms=platforms))
    (folder / "pixi.lock").write_text(LOCK.format(linux=LINUX if linux else ""))
    (folder / "src").mkdir(exist_ok=True)
    script = folder / "src" / "build.py"
    script.write_text("print('building')\n")
    return script


def _script(job: jobs.Job) -> str:
    scripts = list((job.local_dir / jobs.JOB_DIRECTORY).glob("*.sh"))
    assert len(scripts) == 1
    return scripts[0].read_text()


def test_submit_python(shared):
    script = _project(shared / "project")
    job = imod_hpc.submit_python(
        script, shared / "run1", "--fast", cores=16, time="0-02:00:00"
    )
    assert job.local_dir == shared / "project"
    assert str(job.remote_dir) == "/share/project"
    assert job.name == "imodhpc_build"
    text = _script(job)
    assert "#SBATCH --partition=16vcpu" in text
    assert "#SBATCH --nodes=1" in text
    assert "#SBATCH --ntasks=1" in text
    assert "#SBATCH --cpus-per-task=16" in text
    assert "#SBATCH --time=0-02:00:00" in text
    assert "#SBATCH --output=.imod-hpc/imodhpc_build-%j.out" in text
    assert "module load" not in text
    assert (
        "pixi shell-hook --frozen --manifest-path /share/project/pixi.toml)"
    ) in text
    assert "python /share/project/src/build.py /share/run1 --fast" in text
    # the module's mf6 and mpirun win over those of the environment
    assert text.index('eval "$imodhpc_hook"') < text.index(
        'export PATH="$imodhpc_tools$PATH"'
    )
    # activation under `set -u` must not fail on unset variables
    assert (
        text.index("set +u;;")
        < text.index('eval "$imodhpc_hook"')
        < text.index('if [ "$imodhpc_nounset" = 1 ]; then set -u; fi')
    )
    assert "export DASK_NUM_WORKERS=$IMOD_HPC_CORES" in text
    assert "detached-environments" in text
    assert '"$HOME/.imod-hpc/envs"' in text
    assert job.log_path.parent == shared / "project" / ".imod-hpc"
    job.wait(verbose=False)
    assert job.ok


def test_submit_python_options(shared):
    script = _project(shared / "project")
    other = shared / "work"
    job = imod_hpc.submit_python(
        script,
        project=shared / "project",
        environment="build",
        folder=other,
        cores=4,
        time="0-01:00:00",
        name="mybuild",
        python__modules=["gdal/*"],
    )
    assert job.local_dir == other
    text = _script(job)
    assert "--environment build)" in text
    assert "imodhpc_load 'gdal/*'" in text
    assert "#SBATCH --job-name=mybuild" in text


def test_pyproject_manifest(shared):
    folder = shared / "pyproj"
    folder.mkdir()
    (folder / "pyproject.toml").write_text(
        '[project]\nname = "x"\n\n[tool.pixi.workspace]\n'
        'channels = ["conda-forge"]\nplatforms = ["win-64", "linux-64"]\n'
    )
    (folder / "pixi.lock").write_text(LOCK.format(linux=LINUX))
    script = folder / "build.py"
    script.write_text("")
    assert pythonjob.find_manifest(script) == folder.absolute() / "pyproject.toml"
    job = imod_hpc.submit_python(script, time="0-01:00:00")
    assert "--manifest-path /share/pyproj/pyproject.toml" in _script(job)


def test_project_without_linux(shared):
    script = _project(shared / "p1", platforms='["win-64"]')
    with pytest.raises(ValueError, match="pixi workspace platform add linux-64"):
        imod_hpc.submit_python(script, time="0-01:00:00")
    script = _project(shared / "p2", linux=False)
    with pytest.raises(ValueError, match="has no packages for linux-64"):
        imod_hpc.submit_python(script, time="0-01:00:00")
    (shared / "p2" / "pixi.lock").unlink()
    with pytest.raises(ValueError, match="No pixi.lock"):
        imod_hpc.submit_python(script, time="0-01:00:00")


def test_no_project(shared, tmp_path):
    script = shared / "loose.py"
    script.write_text("")
    with pytest.raises(FileNotFoundError, match="No pixi project"):
        imod_hpc.submit_python(script, time="0-01:00:00")


def test_project_not_on_shared_drive(shared, tmp_path):
    script = _project(tmp_path / "local" / "project")
    with pytest.raises(ValueError, match="not on a drive the cluster can see"):
        imod_hpc.submit_python(script, time="0-01:00:00")


def test_python_job_limits(shared):
    script = _project(shared / "project")
    with pytest.raises(ValueError, match="one node"):
        imod_hpc.submit_python(script, cores=200, time="0-01:00:00")
    with pytest.raises(ValueError, match='time="auto"'):
        imod_hpc.submit_python(script, time="auto")


def test_build_then_run(shared):
    script = _project(shared / "project")
    run_folder = shared / "run1"
    build = imod_hpc.submit_python(script, run_folder, time="0-01:00:00")
    run = imod_hpc.submit(run_folder, after=build, ntasks=2, time="0-04:00:00")
    assert run.after == [build]
    assert build.dependents == [run]
    sbatch = [c for c in run.cluster.commands if c.startswith("sbatch")][-1]
    assert f"--dependency=afterok:{build.id}" in sbatch
    assert "mpirun -np 2 mf6 -p" in _script(run)
    with pytest.raises(ValueError, match="give ntasks"):
        imod_hpc.submit(shared / "run2", after=build, time="0-04:00:00")
    with pytest.raises(ValueError, match="give a time"):
        imod_hpc.submit(shared / "run3", after=build, ntasks=1, time="auto")
    with pytest.raises(FileNotFoundError, match="No mfsim.nam"):
        imod_hpc.submit(shared / "run4", ntasks=1, time="0-04:00:00")


def test_cli_python(shared, capsys):
    script = _project(shared / "project")
    code = cli.main(
        [
            "python",
            "--cores",
            "4",
            "--time",
            "0-01:00:00",
            str(script),
            str(shared / "run1"),
            "--verbose",
        ]
    )
    assert code == 0
    assert "Submitted job" in capsys.readouterr().out
    text = _script_in(shared / "project")
    assert "python /share/project/src/build.py /share/run1 --verbose" in text
    assert "#SBATCH --cpus-per-task=4" in text


def _script_in(folder: Path) -> str:
    scripts = list((folder / jobs.JOB_DIRECTORY).glob("*.sh"))
    assert len(scripts) == 1
    return scripts[0].read_text()


def test_path(monkeypatch):
    mounts = {"P:/": "/p/", "//storage005.example/": "/p/"}
    assert paths.path("P:/x/data.nc", mounts) == Path("P:/x/data.nc")  # on Windows
    monkeypatch.setattr(paths, "os", SimpleNamespace(name="posix"))
    assert paths.path("P:/x/data.nc", mounts).as_posix() == "/p/x/data.nc"
    assert paths.path("p:\\x\\data.nc", mounts).as_posix() == "/p/x/data.nc"
    assert paths.path("//storage005.example/x", mounts).as_posix() == "/p/x"
    assert paths.path("/home/me/data.nc", mounts).as_posix() == "/home/me/data.nc"
    assert paths.path("relative.nc", mounts).as_posix() == "relative.nc"


def test_argument_translation():
    mounts = {"P:/": "/p/"}
    assert pythonjob._argument("P:/a/b", mounts) == "/p/a/b"
    assert pythonjob._argument(Path("P:/a/b"), mounts) == "/p/a/b"
    assert pythonjob._argument("--level=3", mounts) == "--level=3"
    assert pythonjob._argument("Q:/a", mounts) == "Q:/a"
    assert pythonjob._argument(42, mounts) == "42"


def test_health_pixi():
    cluster = FakeCluster()
    assert health._pixi(cluster).status == health.WARN
    cluster.run = lambda command, check=True, timeout=120: "pixi 0.84.2\n"  # type: ignore[method-assign]
    result = health._pixi(cluster)
    assert result.status == health.PASS
    assert "0.84.2" in result.detail
