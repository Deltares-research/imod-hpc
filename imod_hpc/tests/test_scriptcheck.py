import textwrap

import imod_hpc
from imod_hpc import cli
from imod_hpc.scriptcheck import FAIL, INFO, WARN, check_script
from imod_hpc.tests.test_python import _project

BUILD = """
import os
import sys
from pathlib import Path

import imod
import xarray as xr
from dask.distributed import Client, LocalCluster

LAYERS = "{share}/project/data/Layers.nc"
KD = "{share}/project/data/kd.nc"
LOCAL = "C:/GISDATA/ahn.tif"
wrapped = imod_hpc.path("{share}/project/data/kd.nc")
relative = "data\\\\kd.nc"
fstring = f"{share}/project/data/{{os.getpid()}}.nc"

cluster = LocalCluster(n_workers=4)
client = Client(cluster)

layers = xr.open_dataset(LAYERS, chunks={{"x": 1000}})
like = imod.util.empty_2d(25.0, 0, 1000, 25.0, 0, 1000)
kd = imod.prepare.Regridder(layers, like).regrid(layers)
simulation = imod.mf6.Modflow6Simulation("model")
simulation = simulation.split(kd)
simulation.write(sys.argv[1])
simulation.run()
answer = input("continue? ")
home = Path.home()
user = os.environ["USERPROFILE"]
"a,b".split(",")
"""

SIMPLE = """
import csv

with open("table.csv") as f:
    rows = list(csv.reader(f))
print(len(rows))
"""


def _write(path, text):
    path.write_text(textwrap.dedent(text))
    return path


def _messages(report, level):
    return [f.message for f in report.findings if f.level == level]


def test_check_build_script(shared):
    script = _project(shared / "project")
    data = shared / "project" / "data"
    data.mkdir()
    (data / "layers.nc").write_bytes(b"x" * 1000)
    (data / "kd.nc").write_bytes(b"x" * 1000)
    _write(script, BUILD.format(share=shared.as_posix()))
    report = check_script(script)
    assert not report.ok
    fails = "\n".join(_messages(report, FAIL))
    warns = "\n".join(_messages(report, WARN))
    # paths
    assert "'C:/GISDATA/ahn.tif' is not on a drive the cluster can see" in fails
    assert "Layers.nc' is a Windows path" in fails
    assert "other upper/lower case (on disk: " in fails
    assert "/project/data/layers.nc)" in fails
    assert "kd.nc' is a Windows path" in fails  # KD, not the wrapped one
    assert fails.count("kd.nc' is a Windows path") == 1
    assert "backslashes" in fails
    assert "{os.getpid()}" not in fails  # f-string: only its start is checked
    # processes and calls
    assert "LocalCluster starts worker processes" in fails
    assert "Client starts worker processes" in fails
    assert "LocalCluster(n_workers=4)" in warns
    assert "simulation.run()" in warns
    assert "input()" in fails
    assert "Path.home()" in warns
    assert "USERPROFILE" in fails
    # benefit
    assert report.benefit == "likely"
    reasons = "\n".join(report.reasons)
    assert "dask" in reasons and "imod" in reasons
    assert "open_dataset" in reasons
    assert "split: splits a simulation" in reasons
    text = str(report)
    assert text.startswith("Script check:")
    assert "Benefit of the cluster: likely" in text


def test_main_guard(shared):
    script = _project(shared / "project")
    _write(
        script,
        """
        from dask.distributed import Client
        import xarray as xr

        def main():
            client = Client(n_workers=4)
            xr.open_mfdataset("*.nc").compute()

        if __name__ == "__main__":
            main()
        """,
    )
    report = check_script(script)
    assert not any("worker processes" in f.message for f in report.findings)
    assert report.ok
    assert report.benefit == "likely"


def test_simple_script(shared):
    script = _project(shared / "project")
    (shared / "project" / "table.csv").write_text("a,b\n")
    _write(script, SIMPLE)
    report = check_script(script)
    assert report.ok
    assert report.findings == []
    assert report.benefit == "unlikely"
    assert "one core" in report.reasons[0]


def test_possible_benefit(shared):
    script = _project(shared / "project")
    _write(script, "import xarray as xr\nprint(xr.DataArray([1, 2]).sum())\n")
    report = check_script(script)
    assert report.benefit == "possible"


def test_check_project_problems(shared, tmp_path):
    script = _project(shared / "p1", platforms='["win-64"]')
    report = check_script(script)
    assert any("linux-64" in m for m in _messages(report, FAIL))
    local = _project(tmp_path / "local")
    report = check_script(local)
    assert any(
        "not on a drive the cluster can see" in m for m in _messages(report, FAIL)
    )
    syntax = shared / "p1" / "src" / "broken.py"
    syntax.write_text("def (:\n")
    assert any("syntax error" in m for m in _messages(check_script(syntax), FAIL))


def test_cluster_paths_pass(shared):
    # On the cluster itself the script has a cluster path: here the share is the
    # cluster side of the mount.
    script = _project(shared / "project")
    _write(script, SIMPLE)
    mounts = {"Q:/": shared.as_posix() + "/"}
    report = check_script(script, mounts=mounts)
    assert _messages(report, FAIL) == []
    report = check_script(script, shared / "project", mounts=mounts)
    assert _messages(report, FAIL) == []


def test_plt_show_is_info(shared):
    script = _project(shared / "project")
    _write(script, "import matplotlib.pyplot as plt\nplt.show()\n")
    report = check_script(script)
    assert report.ok
    assert _messages(report, INFO)


def test_cli_check_script(shared, capsys):
    script = _project(shared / "project")
    _write(script, SIMPLE)
    assert cli.main(["check-script", str(script)]) == 0
    assert "Benefit of the cluster: unlikely" in capsys.readouterr().out
    _write(script, 'x = input("?")\n')
    assert cli.main(["check-script", str(script)]) == 1


def test_submit_python_prints_check(shared, capsys):
    script = _project(shared / "project")
    _write(script, 'x = input("?")\n')
    job = imod_hpc.submit_python(script, time="0-01:00:00")
    assert job.id
    assert "script check: [FAIL]" in capsys.readouterr().out
    imod_hpc.submit_python(script, time="0-01:00:00", check=False)
    assert "script check" not in capsys.readouterr().out
