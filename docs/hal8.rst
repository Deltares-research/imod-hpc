HAL8 notes
==========

What imod-hpc assumes about the Deltares compute facility, and the facility's own
rules. Sources: the Deltareken wiki (pages "Access", "Compute nodes", "Before you
start !", "Example: Use of OpenMPI and IntelMPI on H7") and tests on 2026-12-18.

The cluster
-----------

* Login nodes ``hal8.directory.intra`` (AlmaLinux 8) and ``hal9.directory.intra``
  (AlmaLinux 9). Both submit to the same queue and nodes. Log in with your short
  Windows user name. The login node is for submitting only: processes over 1 GB are
  stopped.
* Compute nodes are virtual machines, started when a job needs one; the first job
  on a partition may wait several minutes.
* The P: drive is ``/p`` on the cluster; your home folder is ``/u/<user>``.
* Partitions (``sinfo`` on 2026-12-18):

  ==========  =====  =======  ==========
  partition   cores  memory   time limit
  ==========  =====  =======  ==========
  1vcpu       1      7.9 GB   32 days
  4vcpu       4      32 GB    32 days
  16vcpu      16     129 GB   32 days
  24vcpu      24     193 GB   24 days
  44vcpu      44     355 GB   24 days
  60vcpu      60     484 GB   24 days
  test        4      32 GB    30 minutes
  ==========  =====  =======  ==========

  Also ``gpu``, ``*_spot`` (emergency advice, TeamCity) and ``4vcpu_ops``; the
  automatic choice does not use these.

MODFLOW 6 on HAL8
-----------------

* Module ``modflow/6.8.2_gcc12.2.0_openmpi4.1.5_petsc3.21.2_netcdf4.9.2`` (also an
  older 6.5.0). imod-hpc loads the newest ``modflow/6.*`` and writes its name in the
  job log; pin a version with its full name in ``[job] modules``.
* Parallel runs start with ``mpirun``, not ``srun``: the module's OpenMPI is built
  without Slurm PMI support, so ``srun mf6 -p`` fails in ``MPI_Init``. ``mpirun``
  reads the Slurm allocation itself. (The wiki's general advice is ``srun``.)
* A parallel run writes ``mfsim.p0.lst``, ``mfsim.p1.lst``, ...; imod-hpc checks all
  of them for "Normal termination".

Responsible use
---------------

From "Before you start !":

* Always give a realistic ``time``: the job and its node are removed when it runs
  out (see :doc:`time`).
* The cores you ask for should be busy: the load of a job should be close to its
  number of cores. A serial model on a 24-core node wastes 23 cores.
* At most about 240 cores at a time per project.
* Up to 44 MPI processes: one 44vcpu node. Avoid jobs over several nodes when the
  cluster is busy: they can wait for days.
* Compute nodes start on demand: a job should do at least 10 to 15 minutes of work.
  Bundle many very short runs into one job (for example with
  :func:`imod_hpc.submit_command` running a script that runs them in turn).
* Report problems via TopDesk (Hydrax self-service portal); the HYDRAX Users Group on
  Teams shares experience.

When the cluster changes
------------------------

Maintenance or a move (for example to AlmaLinux 9 compute nodes) can change host
names, partitions, modules or the MPI setup. imod-hpc reads partitions and resolves
module patterns at run time, so most changes need no action. After maintenance, or
when jobs start failing, run:

.. code-block:: powershell

    imod-hpc check --submit

and see :doc:`troubleshooting`.
