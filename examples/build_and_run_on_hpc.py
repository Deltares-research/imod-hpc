"""
How-to 2: build, split and run an iMOD Python model on the cluster.

The laptop only submits and opens the results: ``build.py`` runs on a cluster node
(regridding on all its cores, splitting, writing), then MODFLOW 6 runs the split
simulation in parallel. Usage (on the laptop, in the examples folder, which must
be on the shared drive)::

    pixi run python build_and_run_on_hpc.py P:/11200000-project/imod-hpc-example
"""

import sys
from pathlib import Path

import imod

import imod_hpc

root = Path(sys.argv[1])  # a folder on P:, which the cluster sees as /p/...
here = Path(__file__).parent
partitions = 4
run_folder = root / "runs" / "cluster_build"

# 1. Check the build script: what may fail on the cluster, and does it pay off?
print(imod_hpc.check_script(here / "build.py"))

# 2. Build on a node. Paths on P: are passed as cluster paths. The first job
#    installs the project's pixi environment on the cluster (a few minutes).
build = imod_hpc.submit_python(
    here / "build.py",
    root / "input" / "k.nc",
    run_folder,
    "--partitions",
    partitions,
    "--dump",
    cores=16,
    time="0-01:00:00",
)
print(f"build: job {build.id}, log {build.log_path}")

# 3. Run after the build succeeded. The simulation does not exist yet, so give the
#    number of processes (one per partition) and a time.
run = imod_hpc.submit(run_folder, after=build, ntasks=partitions, time="0-02:00:00")
print(f"run: job {run.id}, log {run.log_path}")

# 4. Wait for both. You may also close Python now: the jobs go on without the
#    laptop. Run steps 5 and 6 later.
run.wait()

# 5. Open the results. The simulation object lives on the node, so load the
#    dumped copy and point it at the folder it ran in.
simulation = imod.mf6.Modflow6Simulation.from_file(
    next((run_folder / "dump").glob("*.toml"))
)
simulation.directory = run_folder
head = simulation.open_head()  # the partitions merged
chloride = simulation.open_concentration()
print(f"head at the end: {float(head.isel(time=-1).mean()):.3f} m")
print(
    f"chloride at the end, layer 1: {float(chloride.isel(time=-1, layer=0).mean()):.2f} g/l"
)
