How-tos
=======

Two complete examples, with the scripts in the ``examples`` folder of the
repository. Both build the same model: flow and chloride transport in a coastal
box, with a conductivity field on a fine grid (25 m, standing in for GeoTOP or
REGIS) upscaled to model cells of 100 m with xugrid. How-to 3 follows the jobs of
either while they wait and run.

=====================================  ================================================
script                                 what it does
=====================================  ================================================
``make_input.py``                      writes the example input (a NetCDF file)
``build.py``                           builds the model; imported, or run as a script
``local_build_hpc_run.py``             how-to 1: build on the laptop, run on the cluster
``build_and_run_on_hpc.py``            how-to 2: build, split and run on the cluster
``pixi.toml``                          the project, with the Linux platform
=====================================  ================================================

Preparation
-----------

#. Copy the ``examples`` folder to the shared drive, for example to
   ``P:/11200000-project/imod-hpc-example/code``. How-to 2 runs ``build.py`` on the
   cluster, so the project must be where the cluster can see it.
#. Install the environment and make the input, in that folder:

   .. code-block:: console

       pixi install
       pixi run python make_input.py P:/11200000-project/imod-hpc-example/input/k.nc

   ``pixi install`` also writes ``pixi.lock`` for Windows and Linux.
#. Have ssh working and ``imod-hpc check`` passing (:doc:`getting_started`).

How-to 1: build locally, run on the cluster
-------------------------------------------

For a model that builds well on the laptop but runs too long there. Nothing in
the build changes: write the simulation to P: and submit it instead of
``simulation.run()``.

.. literalinclude:: ../examples/local_build_hpc_run.py
   :language: python

.. code-block:: console

    pixi run python local_build_hpc_run.py P:/11200000-project/imod-hpc-example

What happens:

* ``advise`` prints the estimated run time, memory and the options for the number
  of cores (:doc:`time`).
* ``time="auto"`` asks for that time with a safety margin. A run that still runs out
  of time is resubmitted with a longer time while ``wait()`` waits.
* After ``wait()``, ``open_head()`` and ``open_concentration()`` work as after
  ``simulation.run()``: the simulation object on the laptop knows the folder.

Two other ways to do the same: :func:`imod_hpc.enable` (or ``with
imod_hpc.use_hpc():``) makes ``simulation.run()`` itself run on the cluster, and
``MODFLOW6_EXECUTABLE=imod-hpc-mf6`` does it without any code change
(:doc:`user_guide`).

To run in parallel, split before writing (``simulation.split(labels)``, see
``build.py``); imod-hpc starts one MPI process per partition.

How-to 2: build, split and run on the cluster
---------------------------------------------

For a model whose build is heavy (large input, much regridding) or too big for the
laptop's memory. The laptop submits two jobs and opens the results; everything
else runs on the cluster.

The build script, ``build.py``, is an ordinary iMOD Python script. It takes its
input and output as arguments, so it runs unchanged on the laptop and on a node,
and needs no imod-hpc itself:

.. literalinclude:: ../examples/build.py
   :language: python
   :pyobject: main

The script that submits:

.. literalinclude:: ../examples/build_and_run_on_hpc.py
   :language: python

.. code-block:: console

    pixi run python build_and_run_on_hpc.py P:/11200000-project/imod-hpc-example

What happens:

#. ``check_script`` reads ``build.py`` and reports what would fail on Linux and
   whether the cluster pays off (:doc:`build`).
#. The build job runs ``build.py`` on a node with 16 cores, in the project's pixi
   environment (installed on the cluster from ``pixi.lock`` the first time). The
   arguments ``P:/...`` arrive as ``/p/...``. Dask regrids on all 16 cores.
#. ``build.py`` splits the simulation into 4 partitions
   (``imod.prepare.create_partition_labels``) and writes it, plus a dump
   (``--dump``).
#. The run job waits in the queue until the build succeeded (``after=build``), then
   runs MODFLOW 6 on 4 processes. The simulation does not exist when the run is
   submitted, so ``ntasks`` and ``time`` must be given. If the build fails, the run
   is cancelled and ``wait()`` raises :class:`imod_hpc.JobFailed` with the build's
   log.
#. The laptop loads the dumped simulation, points it at the run folder and opens the
   merged results.

Variations:

* **Close the laptop.** After submitting, the jobs need nothing from the laptop.
  Open the results later with step 5 of the script.
* **Estimate the run time from the built model.** Wait for the build
  (``build.wait()``) and submit the run then: ``imod_hpc.submit(run_folder,
  time="auto")`` reads the number of partitions and estimates the time.
* **No dump.** A dump writes all input once more, as NetCDF. For a large model,
  leave out ``--dump`` and analyse the results on the cluster instead, with a
  second Python job after the run (``submit_python(..., after=run)``).
* **More cores or memory for the build.** ``cores=44, memory_gb=300``: the build
  runs on one node, so at most one node's cores and memory.


How-to 3: watch your jobs
-------------------------

Jobs can wait in the queue for hours and run for days, and they do not need the
laptop that submitted them. ``imod-hpc watch`` shows all your jobs on one screen
that refreshes by itself: why a pending job waits and when it is expected to start,
how far a running MODFLOW 6 run is, and the error of a job that failed. It reads the
queue; it does not change anything, and stopping it leaves the jobs alone.

Start it
~~~~~~~~

* **A desktop shortcut,** with the imod-hpc watch icon: run once

  .. code-block:: console

      imod-hpc watch --shortcut

  in the environment with imod-hpc (other options, such as job ids or
  ``--interval``, go into the shortcut). Double-click it to open the watch in a
  window of its own.
* **Double-click** ``scripts\imod-hpc-watch.bat`` in the imod-hpc repository. It
  opens a window of its own.
* **From a terminal** in an environment with imod-hpc:

  .. code-block:: console

      imod-hpc watch --window          a new window (Windows)
      imod-hpc watch                   in this terminal

* **From Python:** ``imod_hpc.watch.watch()``.

Stop it with Ctrl-C, or by closing the window. The jobs go on. Press C to take
the jobs that are over, and the list of changes, off the screen.

If the cluster does not answer for a while (a slow login node, a lost VPN
connection), the screen keeps the jobs as they were, says so in a line under the
header, and tries again at the next refresh. Only if the very first refresh fails
does ``watch`` stop, as that is more likely a setting than the network.

What you see
~~~~~~~~~~~~

.. code-block:: text

    imod-hpc watch  2026-12-19 08:12:30, every 30 s
    Ctrl-C stops watching; the jobs go on. C clears the jobs that are over.

      316572  imodhpc_build                 PENDING     16vcpu, 16 cores
              waiting  Priority, expected start 2026-12-19 09:40

      316571  imodhpc_run                   RUNNING     44vcpu, 16 cores
              time     1:52:10 of 6:00:00 (31%)
              progress 37% (148 of 400 time steps), about 3:11 to go
              |     Solving:  Stress period:    15    Time step:     9

    Changes:
      07:58 316571 PENDING -> RUNNING

One block per job: job id, name, state, partition and cores, then

``waiting``
    For a pending job: Slurm's reason (see `Why a job waits`_) and the expected
    start. The expected start is Slurm's estimate and moves as other jobs finish
    early or are submitted.
``time``
    Time used of the time limit. For a job that is no MODFLOW 6 run, such as a
    Python build, this share is the only measure of progress.
``progress``
    For a MODFLOW 6 run: the time steps done of all time steps, read from the
    simulation listing (``mfsim.lst``, or ``mfsim.p0.lst`` of a parallel run),
    which MODFLOW writes as it goes. The time to go assumes the pace so far. If
    that is beyond the time limit, the line ends with ``MORE than the time limit``.
``|``
    The last line of the job log: the last thing the job printed. Of a job that
    failed, the last 6 lines, which normally hold the error.

Jobs stay on the screen when they are over, with their final state (COMPLETED,
FAILED, TIMEOUT, CANCELLED). Jobs you submit while watching appear by themselves.
``Changes`` lists the latest changes of state with their time.

Why a job waits
~~~~~~~~~~~~~~~

Slurm keeps one queue per partition, ordered by priority, and gives the reason a
pending job does not start yet:

``Resources``
    Your job is **first in line**: nothing ahead of it, but not enough free cores
    or memory in its partition. It starts as soon as running jobs end, or, on HAL8,
    when a new node is up (nodes are started on demand, which takes minutes).
``Priority``
    **Other jobs are ahead** of yours in the queue and go first. Your job moves up
    as they start; when it is first, the reason becomes ``Resources``.
``Dependency``
    It waits for the job it was chained to (``after=``).
``DependencyNeverSatisfied``
    The job it waited for failed: it will never start (see below).

The priority of a job is a sum of weighted factors. On HAL8 (settings of
2026-12-18, ``scontrol show config``):

==================  ======  ==================================================
factor              weight  higher when
==================  ======  ==================================================
fair share          10000   you (your account) used little of the cluster lately;
                            past use counts half after 5 days
age                 1000    the job waited longer
job size            1000    the job asks for more cores
partition, QOS      1000    each: set by the administrators
==================  ======  ==================================================

So after a week of many large runs your new jobs come after those of colleagues
who ran little, and the longer a job waits, the higher it gets. ``sprio -j <job
id>`` on the cluster shows the factors of a pending job, ``sshare`` your fair
share.

Lower in the queue does not always mean later: the scheduler **backfills**. A job
further back starts early if it fits on free nodes without delaying the start of
any job ahead of it. Whether it fits depends on its time limit, so a job with a
**realistic time limit** (``time="auto"``, :doc:`time`) slips into gaps that a job
asking for days never fits in. Fewer cores, or a partition with free nodes, can
help in the same way.

Choose what to watch
~~~~~~~~~~~~~~~~~~~~

.. code-block:: console

    imod-hpc watch 316571 316572       only these jobs
    imod-hpc watch --interval 60       refresh every minute (default [wait] poll_seconds)
    imod-hpc watch -n 5                the last 5 lines of each log
    imod-hpc watch --until-done        stop when all watched jobs are over
    imod-hpc --profile hal9 watch      the jobs of another profile

Each refresh asks the cluster once for the whole queue, and once more for each job
that left it, and reads the end of the log and listing files on the shared drive.
A refresh every 30 s or more is fine for days.

When something is wrong
~~~~~~~~~~~~~~~~~~~~~~~

**A job FAILED.** The last lines of its log are on the screen. The whole log:

.. code-block:: console

    imod-hpc log 316571 -n 0
    imod-hpc status 316571            state, time, progress and the end of the log

The log is ``<job name>-<job id>.out`` in the run folder (in ``.imod-hpc`` for a
Python job). See :doc:`troubleshooting` for common errors.

**MORE than the time limit.** At its pace so far the run will be killed at its time
limit (TIMEOUT). Slurm does not let you extend a running job (on HAL8 the
servicedesk can). Let it run: a Python session that waits for the job
(``job.wait()``, ``imod_hpc.run``) submits it again with a longer time
(``[wait] resubmit``); otherwise submit it again yourself with ``time="auto"`` or a
longer time. The pace of the first time steps is often not that of the rest, so
watch it a while before you act.

**A pending job never starts.** ``DependencyNeverSatisfied``: the job it waits for
failed, so it will wait forever; cancel it (``imod-hpc cancel <job id>``).

**No progress line.** The job is no MODFLOW 6 run in its folder (a Python job that
runs MODFLOW in a subfolder has none), or the listing has no time step yet. The
``time`` line still shows the share of the time limit used.

**No log line.** The job has not printed anything yet, or prints in blocks: in a
Python job use ``print(..., flush=True)`` or ``python -u``.
