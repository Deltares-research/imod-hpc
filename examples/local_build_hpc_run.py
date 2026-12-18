"""
How-to 1: build an iMOD Python model on your laptop, run it on the cluster.

Usage (on the laptop, in the examples folder)::

    pixi run python local_build_hpc_run.py P:/11200000-project/imod-hpc-example
"""

import sys
from pathlib import Path

from build import build_simulation, model_grid, open_input, regrid_k

import imod_hpc

root = Path(sys.argv[1])  # a folder on P:, which the cluster sees as /p/...

# 1. Build on the laptop, as usual.
k = open_input(root / "input" / "k.nc")
simulation = build_simulation(regrid_k(k, model_grid(k)))

# 2. Write to the shared drive. (A folder elsewhere is copied to the staging
#    folder first, see [paths] staging.)
simulation.write(root / "runs" / "local_build")

# 3. See what the run needs, then submit it. time="auto" asks for the estimated
#    time with a margin; a run that still runs out of time is resubmitted with a
#    longer time while you wait.
print(imod_hpc.advise(simulation))
job = imod_hpc.submit(simulation, time="auto")
print(f"submitted job {job.id}, log {job.log_path}")
job.wait()

# 4. Open the results, as after simulation.run().
head = simulation.open_head()
chloride = simulation.open_concentration()
print(f"head at the end: {float(head.isel(time=-1).mean()):.3f} m")
print(
    f"chloride at the end, layer 1: {float(chloride.isel(time=-1, layer=0).mean()):.2f} g/l"
)
