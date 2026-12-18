Roadmap
=======

Plans for imod-hpc beyond the Deltares compute facility (HAL8). Nothing here is
scheduled; it records what is known and what each step would take.

The common step: file exchange over SSH
---------------------------------------

Every cluster below lacks the shared drive (P:) that HAL8 has. imod-hpc now hands
files over through that drive, or copies them to a staging folder on it. A second
way of exchanging files is needed first:

* ``[paths] exchange = "shared"`` (now) or ``"ssh"``: pack the simulation (or
  Python project) folder, send it over the SSH connection to a working folder on the
  cluster (``tar`` piped through ``ssh``, one compressed stream; Windows has ``tar``
  and ``ssh``), run there, and fetch the results back when the job is over.
* Python jobs (:func:`imod_hpc.submit_python`) also need their input sent, and the
  environment installed from the login node if compute nodes have no internet.
* Large input that is used by many runs should be sent once and reused.

This serves Snellius, a single Azure VM and any other Slurm cluster outside the
Deltares network.

SURF Snellius
-------------

Snellius, the Dutch national supercomputer, is used by PhD students who work with
iMOD. No project at Deltares uses it yet. Facts below come from public guides of
projects and universities (December 2026), as SURF's own documentation requires a
login; check them on the system.

* Slurm. Login ``snellius.surf.nl`` with an SSH key uploaded in SURF's user portal.
* Partitions: ``rome`` (128 cores, 224 GB usable per node), ``genoa`` (192 cores,
  336 GB), ``fat_rome``, ``fat_genoa`` (1.5 TB), ``himem_4tb``, ``himem_8tb``. The
  smallest allocation is 1/8 node (16 cores on rome, 24 on genoa), charged by cores
  or memory, whichever is larger. Maximum time 120 hours. Default partition rome.
* Accounting in SBU (about 1 SBU per core-hour on rome and genoa, 1.5 on
  fat_genoa). A login belongs to a person and a project; ``accinfo`` and
  ``budget-overview`` show the budget. Fat and high-memory nodes need their own
  budget. Access: NWO small compute (up to 1 million SBU), NWO large compute, or a
  direct contract with SURF.
* Storage: home 200 GB (backed up); ``/scratch-shared/$USER`` (8 TB, files
  untouched for 14 days are deleted); ``/projects/0/<project>`` (not backed up). No
  Deltares drive.
* Software: EasyBuild modules (``module load 2024``, ``foss/2024a``), MPI started
  with ``srun``, Apptainer as the only container engine. No MODFLOW 6 module was
  found in the guides.

What imod-hpc needs for Snellius:

#. File exchange over SSH (above), working folder on ``/scratch-shared``, results
   fetched before the 14-day cleanup.
#. A built-in ``snellius`` profile: host, ``auto_partitions = "^(rome|genoa)$"``,
   ``mpi_launcher = "srun -n {ntasks}"``, modules, ``account``.
#. Placement in steps of 1/8 node (cores and memory), also in :func:`imod_hpc.advise`.
#. Cost in SBU next to the time in :func:`imod_hpc.estimate` and
   :func:`imod_hpc.advise`; the remaining budget (``accinfo``) in ``imod-hpc check``.
#. MODFLOW 6: build it with PETSc from source, use an Apptainer image, or install
   it from conda-forge in a pixi environment. To be tested, also whether a parallel
   build works with Snellius's MPI.
#. A benchmark on Snellius, as on HAL8, to calibrate the run time estimate.

To find out on the system: whether non-interactive SSH with a key works (no
MFA prompt); whether Snellius can be reached from the Deltares network; internet
access from compute nodes; the ``--account`` a job needs.

Azure
-----

Azure subscriptions (for example a sandbox for experiments) and Azure-hosted VMs
are typically not connected to the Deltares network, so there is no P:. Options,
best fit first:

#. **A single VM with Slurm installed** (single node). imod-hpc works as on HAL8
   apart from the file exchange: another profile (host, partitions, modules) plus
   exchange over SSH. HBv4 VMs (176 cores, high memory bandwidth) suit MODFLOW 6.
   Use the sandbox to measure speed and cost against HAL8.
#. **Azure CycleCloud with Slurm**: Slurm on VMs that grow and shrink with the
   queue. To imod-hpc this is HAL8 with other settings; storage through Azure
   NetApp Files, Azure Files or a Lustre file system, or exchange over SSH.
#. **Azure Batch**: pay per job, no cluster to maintain; suits many independent
   runs (ensembles, sensitivity analysis). Needs a second scheduler backend in
   imod-hpc (submit, state and cancel through the Azure Batch SDK) and file exchange
   through Blob Storage (azcopy).
#. **Kubernetes (AKS)**: only if Deltares runs one for this already; MPI needs
   extra operators and storage claims. Not recommended.

To find out: whether port 22 to an Azure VM is reachable from the Deltares network
(otherwise Azure Bastion or a VPN gateway); what the sandbox allows (resource
groups, storage and Batch accounts, CycleCloud and marketplace images); its budget.

Other clusters
--------------

Any Slurm cluster works through a profile (host, partitions, modules, MPI launcher)
once file exchange over SSH exists. Scheduler and file exchange are kept apart in
imod-hpc so that a second scheduler (Azure Batch, PBS) can be added without
changing the rest.

Also open
---------

* HAL9 (the AlmaLinux 9 login node of HAL8) has no MODFLOW module yet; switch the
  default profile when it does.
* Python jobs: run a function or notebook cell, not only a script (it would need
  the function's code and data sent to the node).
* Published documentation (GitHub Pages) when wanted.
