"""
imod-hpc: run MODFLOW 6 simulations made with iMOD Python on a Slurm cluster.

Ways to use it, from explicit to implicit:

* :func:`estimate` and :func:`advise` help choose the time and the number of
  cores;
* :func:`submit`, :func:`run`, :func:`chain`, :func:`submit_command` and
  :func:`submit_script` give a :class:`Job` to follow, wait for or cancel;
* :func:`enable` / :func:`use_hpc` make ``Modflow6Simulation.run()`` run on the
  cluster;
* ``MODFLOW6_EXECUTABLE=imod-hpc-mf6`` does the same without code changes;
* the ``imod-hpc`` command line.
"""

__version__ = "0.1.0"

from imod_hpc.cluster import Cluster, SlurmError
from imod_hpc.config import Config, load_config
from imod_hpc.hook import disable, enable, is_enabled, use_hpc
from imod_hpc.jobs import (
    Job,
    JobFailed,
    chain,
    dependency,
    run,
    submit,
    submit_command,
    submit_script,
)
from imod_hpc.partitions import DELTARES, Partition, Placement, choose, place
from imod_hpc.paths import to_local, to_remote
from imod_hpc.runtime import Advice, Estimate, ModelSize, advise, estimate, model_size
