User guide
==========

.. contents::
   :local:
   :depth: 1

How it works
------------

1. Your simulation is written to a folder, as for a local run.
2. imod-hpc writes a job script into that folder (in ``.imod-hpc/``) and hands it to
   Slurm over ssh (``sbatch``).
3. The job runs on a compute node, in the same folder: the cluster sees your P: drive
   as ``/p``. MODFLOW output goes to that folder, as usual.
4. imod-hpc asks Slurm for the state of the job until it is over.

Nothing is uploaded: the shared drive is the exchange. A folder outside it (for
example on C:) is copied to the staging folder on P: first, and the results are
copied back when the job is over (``[paths] staging``, see :doc:`settings`).

A cluster without the shared drive (Snellius, a VM in Azure) gets the folder over
ssh instead; see `Clusters without the shared drive`_.

Which models
------------

Anything that is a written MODFLOW 6 simulation: a folder with ``mfsim.nam``.

* **iMOD Python**: a ``Modflow6Simulation`` after ``simulation.write(folder)``.
* **FloPy**: an ``MFSimulation`` after ``simulation.write_simulation()``.
* **Any other tool**: give the folder.

.. code-block:: python

    imod_hpc.submit(imod_simulation)
    imod_hpc.submit(flopy_simulation)
    imod_hpc.submit("P:/11200000-project/model")

imod-hpc needs only Python; iMOD Python is needed only for :func:`imod_hpc.enable`.

Ways to use it
--------------

Choose what suits your workflow; they can be mixed.

Submit and follow
~~~~~~~~~~~~~~~~~

:func:`imod_hpc.submit` returns at once with a :class:`imod_hpc.Job`:

.. code-block:: python

    job = imod_hpc.submit(simulation, time="0-06:00:00")
    job.state()          # PENDING, RUNNING, COMPLETED, FAILED, ...
    job.done()           # over, successful or not?
    job.log()            # last lines of the job log
    print(job.status())  # state, time used, progress, why it waits, end of the log
    job.progress()       # share of the MODFLOW time steps done
    job.follow()         # print the log as it grows, until the job is over
    job.wait()           # block until done; raises JobFailed unless COMPLETED
    job.cancel()

A job of an earlier session: ``imod_hpc.Job.from_id("316310")``. ``job.wait()``
prints the progress of a MODFLOW run each whole percent; ``job.wait(follow=True)``
(``--follow`` on the command line) prints the job log as it grows instead.

:func:`imod_hpc.run` submits and waits in one call, like ``simulation.run()``.

Many runs
~~~~~~~~~

Side by side: submit them all, wait afterwards. The cluster runs them as nodes
become free.

.. code-block:: python

    jobs = [imod_hpc.submit(folder, time="0-04:00:00") for folder in folders]
    for job in jobs:
        job.wait()

One after another, each starting when the previous one succeeded (for example time
slices that start from the previous result): :func:`imod_hpc.chain`, or ``after=``
with :func:`imod_hpc.submit`. The jobs wait in the queue, not on your laptop: you
may close Python after submitting.

.. code-block:: python

    jobs = imod_hpc.chain(folders, time="1-00:00:00")
    job = imod_hpc.submit(folder, after=jobs[-1])            # after it succeeded
    job = imod_hpc.submit(folder, after="afterany:316310")   # any Slurm dependency

Keep ``simulation.run()``
~~~~~~~~~~~~~~~~~~~~~~~~~

For existing iMOD Python scripts: :func:`imod_hpc.enable` makes
``Modflow6Simulation.run()`` submit the simulation and wait, so the rest of the
script works unchanged.

.. code-block:: python

    imod_hpc.enable(time="0-06:00:00")
    simulation.run()          # runs on the cluster
    imod_hpc.disable()

    with imod_hpc.use_hpc(partition="44vcpu"):
        simulation.run()      # only within the block

No code changes
~~~~~~~~~~~~~~~

``imod-hpc-mf6`` stands in for the mf6 executable: run in a simulation folder, it
submits the simulation, waits, prints the job log and exits with 0 on success.

* iMOD Python: set the environment variable ``MODFLOW6_EXECUTABLE`` to
  ``imod-hpc-mf6``; every ``simulation.run()`` then runs on the cluster.
* FloPy: ``exe_name="imod-hpc-mf6"`` when creating the ``MFSimulation`` (or set
  ``simulation.exe_name``). Do not use ``processors=`` in ``run_simulation``: a split
  simulation runs in parallel by itself.
* Your own scripts that start mf6 through a setting or variable.

Settings for these runs come from the settings files only.

Command line
~~~~~~~~~~~~

.. code-block:: console

    imod-hpc check [--dir P:\...] [--submit]    health check
    imod-hpc submit <folder> [--partition ...] [--time ...] [--ntasks N] [--after ID] [--wait]
    imod-hpc command "<shell command>" --folder <folder> [--cpus N] [--module NAME]
    imod-hpc status [job id] [--all] [-n LINES]  the queue, or one job in detail
    imod-hpc log <job id> [-n LINES] [--follow]  the job log; --follow as it grows
    imod-hpc watch [job id ...] [--window]       all your jobs, refreshing; --window
                                                 in a new window (Windows)
    imod-hpc cancel <job id>
    imod-hpc fetch <job id> [--keep]             bring the results home (over ssh, staged)
    imod-hpc config                              the settings in force, and their files
    imod-hpc profiles                            the available profiles
    imod-hpc --profile hal9 <command>            use a profile

Clusters without the shared drive
---------------------------------

A cluster that cannot see P: gets the simulation folder over ssh. Choose it per
profile with ``[paths] exchange = "ssh"``; a project can use several clusters, one
profile each, and switch between them without changing its code:

.. code-block:: toml

    # imod-hpc.toml in the project
    [profiles.other.cluster]
    host = "login.example.org"
    user = "jdoe"

    [profiles.other.paths]
    exchange = "ssh"
    remote_work = "$HOME/imod-hpc"     # on the cluster

.. code-block:: python

    job = imod_hpc.submit("models/run1", cluster=imod_hpc.load_config(profile="other"))
    job.wait()      # sends nothing more: fetches the results into models/run1

1. ``submit`` sends the folder (one compressed stream) to ``remote_work`` /
   *project* / *the folder's path in the project*, where the project is the
   nearest folder above with ``imod-hpc.toml``, ``pixi.toml`` or ``.git``. Folders
   next to each other in the project are next to each other on the cluster.
2. While the job runs, ``status``, ``log``, ``watch`` and ``wait()`` read its log
   and progress over ssh.
3. When it is over, ``wait()`` fetches the files the job wrote into the folder, and
   removes the folder on the cluster (``[paths] keep_remote = true`` keeps it). A
   job submitted ``after`` another in the same folder runs in that folder on the
   cluster, which stays until both are over.

Results can also be fetched later, from another session: ``imod-hpc fetch <job
id>`` or ``imod_hpc.Job.from_id(...).fetch()``. imod-hpc keeps a record of each job
it submits in ``~/.imod-hpc/jobs``, by cluster and job id, so that it knows where
a job's files are. Python jobs (:func:`imod_hpc.submit_python`) still need the
shared drive.

Parallel runs
-------------

A simulation split into partitions (iMOD Python ``Modflow6Simulation.split``, FloPy
``Mf6Splitter``) runs in parallel with one MPI process per partition: imod-hpc counts
the flow models in ``mfsim.nam``, asks Slurm for that many cores and starts
``mf6 -p``. Override with ``ntasks=``.

.. code-block:: python

    labels = imod.prepare.create_partition_labels(idomain, 16)
    split = simulation.split(labels)
    split.write("P:/11200000-project/runs/parallel")
    imod_hpc.submit(split, time="0-12:00:00")   # 16 processes on a 16vcpu node
    split.open_head()                            # merged as usual

On HAL8, up to 44 processes fit on one node; that is usually the fastest choice.

Other work on a compute node
----------------------------

Preprocessing, postprocessing or a whole Python workflow, too heavy for your laptop
and not allowed on the login node. A Python script, such as a model build, runs in
your project's pixi environment with :func:`imod_hpc.submit_python`; see
:doc:`build`:

.. code-block:: python

    build = imod_hpc.submit_python(
        "P:/11200000-project/code/src/build.py", "P:/11200000-project/runs/base",
        cores=44, time="0-03:00:00",
    )
    imod_hpc.submit("P:/11200000-project/runs/base", after=build, ntasks=16)

Any shell command:

.. code-block:: python

    imod_hpc.submit_command(
        "pixi run python build_and_run.py",
        "P:/11200000-project/code",
        cpus_per_task=16,
        time="1-00:00:00",
    )

Or a job script of your own, with your own ``#SBATCH`` lines:
:func:`imod_hpc.submit_script`.

Choosing partition, cores and time
----------------------------------

* ``partition="auto"`` (default) takes the smallest node with enough cores (and
  ``memory_gb``, if given), from the partitions Slurm reports. ``test`` is for short
  trials (at most 30 minutes).
* ``time`` is a hard limit: the job is killed when it runs out. Give a realistic
  estimate with some margin, ``"days-hours:minutes:seconds"``, or ``"auto"`` to let
  imod-hpc estimate it. A time beyond the partition's limit is refused before
  submission. A job that runs out of time is resubmitted with a longer time while
  you wait for it. See :doc:`time`, also for choosing the number of cores.
* ``memory_gb`` if a run needs more memory than its cores bring (for example a
  large serial model: ``1vcpu`` nodes have 7.9 GB).
