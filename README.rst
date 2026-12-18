imod-hpc
========

Run MODFLOW 6 simulations made with `iMOD Python <https://deltares.github.io/imod-python/>`_
on a Slurm cluster, from your own workstation. The defaults are those of the Deltares
compute facility (HAL8), but every cluster setting can be changed.

imod-hpc writes a Slurm job script next to the simulation, submits it over ssh, and
follows the job. Files are not uploaded: the cluster reads and writes the simulation
folder on a shared drive (P: is ``/p`` on HAL8). A simulation written elsewhere is
copied to a staging folder on the shared drive first, and its results are copied back.

Ways to use it
--------------

Pick whichever suits your workflow.

**Explicit: submit and follow jobs.**

.. code-block:: python

    import imod_hpc

    simulation.write("P:/11200000-project/runs/base")
    job = imod_hpc.submit(simulation, time="0-06:00:00")  # returns at once
    job.state()   # PENDING, RUNNING, COMPLETED, ...
    job.wait()    # blocks; raises imod_hpc.JobFailed unless it completed
    head = simulation.open_head()

    imod_hpc.run(simulation)  # submit and wait in one go

A simulation split with ``Modflow6Simulation.split`` runs in parallel
(``srun mf6 -p``), with one MPI process per partition, read from ``mfsim.nam``.
The partition is chosen automatically, or set ``partition=`` yourself.

**Many runs.** Submit them all and wait afterwards, or chain them:

.. code-block:: python

    jobs = [imod_hpc.submit(folder) for folder in folders]   # side by side
    for job in jobs:
        job.wait()

    jobs = imod_hpc.chain(folders)   # one after another, each after the previous succeeded
    job = imod_hpc.submit(folder, after=jobs[-1])  # or any Slurm dependency: after="afterany:1234"

**Other work on a compute node** (pre- or postprocessing, a whole Python workflow):

.. code-block:: python

    imod_hpc.submit_command("pixi run python build_and_run.py", "P:/project/code",
                            cpus_per_task=16, time="1-00:00:00")
    imod_hpc.submit_script(my_own_sbatch_text, "P:/project/run")

**Keep ``simulation.run()``.** Make iMOD Python's own run method use the cluster:

.. code-block:: python

    imod_hpc.enable(time="0-06:00:00")   # until imod_hpc.disable()
    simulation.run()

    with imod_hpc.use_hpc(partition="44vcpu"):   # only within the block
        simulation.run()

**No code changes at all.** ``imod-hpc-mf6`` stands in for the mf6 executable. Set

.. code-block:: console

    set MODFLOW6_EXECUTABLE=imod-hpc-mf6

and every ``Modflow6Simulation.run()``, and every script that starts MODFLOW through
that variable, runs on the cluster.

**Command line.**

.. code-block:: console

    imod-hpc check [--submit]               # health check, see below
    imod-hpc profiles                       # the available profiles
    imod-hpc submit P:\project\run --time 0-02:00:00 --wait
    imod-hpc command "pixi run python post.py" --folder P:\project --cpus 4
    imod-hpc status [job id]
    imod-hpc cancel <job id>
    imod-hpc config                         # the settings in force

Settings
--------

Defaults are built in (Deltares HAL8). Change them in ``~/.imod-hpc.toml``
(personal), ``imod-hpc.toml`` in the project folder, the file in ``IMOD_HPC_CONFIG``,
or per call (``submit(..., partition="44vcpu")``). See ``imod-hpc.example.toml``.

**Profiles** are named sets of settings: ``hal8`` (default) and ``hal9`` are built
in; add your own as ``[profiles.<name>]`` tables, for example for a VM in the cloud.
Choose one with ``load_config(profile=...)``, ``imod-hpc --profile ...``, the
environment variable ``IMOD_HPC_PROFILE`` or ``profile = "..."`` in a settings file.

Resilience to changes of the cluster
------------------------------------

* **Partitions** are read from ``sinfo`` when submitting; the built-in table is only
  a fallback. A partition that no longer exists, or a time beyond its limit, is
  refused before submission (Slurm would leave such a job pending forever).
* **Modules** may be patterns: the default ``modflow/6.*`` loads the newest MODFLOW 6
  module on the compute node and writes its name in the job log. Give the full name
  to pin a version.
* **MPI**: the launch command is a setting (``mpi_launcher``). On HAL8 ``srun``
  cannot start the MODFLOW module's OpenMPI (built without Slurm PMI support), so
  the default is ``mpirun -np {ntasks}``.
* **Health check**: ``imod-hpc check`` tests the settings, login, Slurm, partitions,
  modules and the shared drive; ``--submit`` also runs a small parallel MODFLOW 6
  job. Run it after maintenance, or when jobs start failing.

.. code-block:: console

    imod-hpc check --dir P:\project\scratch --submit
    imod-hpc --profile hal9 check

Requirements
------------

* ssh to the login node with a key, without a password prompt (``ssh -o
  BatchMode=yes user@hal8.directory.intra hostname`` must work):

  .. code-block:: powershell

      ssh-keygen -t ed25519
      type $env:USERPROFILE\.ssh\id_ed25519.pub | ssh <user>@hal8.directory.intra "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys && chmod 700 ~/.ssh && chmod 600 ~/.ssh/authorized_keys"

* the simulation on the shared drive, or ``[paths] staging`` set;
* on the cluster itself imod-hpc runs the Slurm commands directly, without ssh.

Deltares HAL8: good practice
----------------------------

From the Deltareken wiki:

* always give a realistic ``time``: the job is killed when it runs out;
* the cores you ask for should be busy (LoadAvg close to the number of cores);
* up to 44 MPI processes: one 44vcpu node; avoid multi-node jobs when the cluster is busy;
* at most about 240 cores at a time per project;
* compute nodes start on demand (minutes): bundle very short runs into one job;
* the login node is for submitting only (processes over 1 GB are killed).

Development
-----------

.. code-block:: console

    pixi run tests
    pixi run format
    pixi run lint
    pixi run mypy_lint

License
-------

Copyright (c) 2026 Deltares. All rights reserved. For internal use within Deltares
only; see ``LICENSE``.
