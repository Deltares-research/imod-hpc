Roadmap
=======

Plans for imod-hpc beyond the Deltares compute facility (HAL8). Nothing here is
scheduled; it records what is known and what each step would take.

Design
------

Two requirements shape what comes next:

* **Several clusters within one project.** A project may run on HAL8 today,
  Snellius next month and an Azure VM for an ensemble, without changing its code.
* **Snakemake workflows.** A workflow either runs on the workstation and sends single
  build or run rules to a cluster, or runs as a whole on a cluster.

Every cluster below lacks the shared drive (P:) that HAL8 has. imod-hpc hands files
over through that drive, or copies them to a staging folder on it. A second way of
exchanging files is needed first, and it has to fit both requirements.

Several clusters in one project
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

#. **A cluster is a profile, and each profile has its own file exchange**:
   ``[paths] exchange = "shared"`` (HAL8: through P:, as now) or ``"ssh"`` (pack the
   folder, send it over the SSH connection as one compressed ``tar`` stream, run
   there, fetch the results when the job is over). Choosing another cluster is
   choosing another profile (``profile=``, ``--profile``); the project's code stays
   the same.
#. **Paths relative to the project.** Over SSH a folder goes to
   ``[paths] remote_work`` / *project* / *the folder's path in the project*, where the
   project is the folder with ``imod-hpc.toml``, ``pixi.toml`` or ``.git`` above it.
   Folders next to each other in the project are next to each other on the cluster,
   so a simulation that reads another one's output finds it.
#. **The workstation is the hub.** The project folder on the workstation is the one
   source of truth: results of cluster A reach cluster B by being fetched to the
   project and sent on. Clusters often cannot reach each other.
#. **Jobs are known by cluster and job id.** Job ids are unique on one cluster only.
   A record per job on the workstation (cluster, local folder, cluster folder,
   exchange) lets :meth:`imod_hpc.Job.from_id`, ``imod-hpc status``, ``log``, ``watch``
   and a later fetch find a job of an earlier session on any cluster.
#. **Dependencies across clusters are waited for by imod-hpc** (or by Snakemake,
   below); Slurm dependencies stay within one cluster.
#. **Settings per cluster** live in the project's ``imod-hpc.toml`` as
   ``[profiles.<name>.*]``: account, partitions, modules, the MODFLOW 6 executable.
   The constants of the run time estimate get a set per cluster, from a benchmark on
   each.
#. Later: a cache per cluster of large input used by many runs (sent once, by
   content), and ``profile = "auto"`` choosing a cluster by queue, budget or cost.

Snakemake
~~~~~~~~~

One Snakefile serves both ways of running:

#. **A rule on a cluster, the workflow on the workstation.** A build or run rule calls
   imod-hpc, which waits, fetches the results and returns the job's success as its
   exit code, so Snakemake sees the rule's output files::

       rule run_model:
           input: "models/{scenario}/mfsim.nam"
           output: "models/{scenario}/heads.hds"
           resources: hpc_jobs=1
           shell: "imod-hpc --profile {config[hpc]} submit models/{wildcards.scenario} --time auto --wait"

   imod-hpc needs a firm contract on the command line for this: ``--wait`` blocks
   and fetches, the exit code is not 0 on failure, Ctrl-C cancels the job, and a
   rule that is started again while its job still runs (Snakemake was stopped) waits
   for that job instead of submitting a second one. ``--resources hpc_jobs=N`` limits
   the jobs at a time. Rules of one workflow can use different clusters this way,
   through the workstation as the hub.
#. **The whole workflow on a cluster.** imod-hpc sends the project, installs its
   pixi environment there (as :func:`imod_hpc.submit_python` does), and starts a
   small driver job that runs ``snakemake``. Inside it the same rules call imod-hpc,
   which submits with the local executor; the rules keep ``time = "auto"``, the
   resubmission after a timeout and the estimates. The results are fetched when the
   driver is done. A driver job that runs out of time is submitted again; Snakemake
   goes on where it stopped. Snakemake's own Slurm executor plugin remains an
   alternative, without those features.

Steps
~~~~~

#. ``[paths] exchange = "ssh"``, project-relative cluster folders and job records.
   Tested on HAL8 alone, with two profiles for the same cluster: ``hal8`` (shared)
   and one with ``exchange = "ssh"`` and a simulation on C:, used as two clusters in
   one project.
#. The command line contract for Snakemake rules, an example Snakefile, and a
   workflow that uses both profiles.
#. Python jobs over SSH (send the project, install the environment from the login
   node if compute nodes have no internet), then the driver job for whole workflows.
#. Profiles for Snellius and an Azure VM (below).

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
