Time and cores
==============

Every job asks for a **time** (Slurm ``--time``) and a number of **cores**. Both
matter more than they seem: the time is a hard limit, and both decide how long the
job waits before it starts.

.. important::

   When the time runs out, Slurm kills the job, whether MODFLOW is done or not,
   and the compute node is erased. Ask for enough time, with a margin, but not
   much more: the HAL8 wiki asks for "your best conservative estimate"
   ("Before you start !").

Why the time matters
--------------------

* **Too short** and the run is lost. At the limit Slurm stops MODFLOW (on HAL8 it is
  killed 30 seconds after the warning signal) and the job ends as ``TIMEOUT``.
  The output files keep what was written up to then; the listing has no "Normal
  termination". MODFLOW 6 cannot continue a stopped run: the next attempt starts
  from the start.
* **Much too long** and the job may start later. Slurm uses the time limits to fit
  jobs into the gaps between other jobs (backfill scheduling, on HAL8
  ``sched/backfill``): a job that says it
  needs two days does not fit into a gap of six hours.
* The limit cannot exceed the partition's (24 or 32 days on HAL8, 30 minutes on
  ``test``): imod-hpc refuses such a time before submitting.
* While a job is **pending** you can still change its time:
  ``job.set_time("2-00:00:00")``. Once it **runs**, only the cluster administrators
  can (on HAL8: ask the servicedesk, wiki "How to adjust TimeLimit on running job?").
* The time counts from the start of the job: the minutes a new node needs to start
  (see below) are not part of it.

Estimate the time
-----------------

imod-hpc estimates the run time from the size of the written simulation: the active
cells of all models (flow and transport) times the number of time steps, divided by
a throughput.

.. code-block:: python

    import imod_hpc

    print(imod_hpc.estimate("P:/project/runs/slice_12"))
    # 2,400,000 active cells x 10 time steps, 1 process(es): run time about 4 min,
    # memory about 4.0 GB; ask for 0-00:30:00 (x3). Based on the HAL8 benchmark ...

Larger models need more solver iterations per time step, so the throughput falls
slowly with the number of cells. A parallel run costs more core hours than a serial
one (see the benchmark below).

The throughput is what decides the accuracy:

* **With a reference run** (best): a finished run of a similar model, for example
  the previous slice of a sequence, the same model with a coarser grid, or the
  same model over a few stress periods. imod-hpc reads its run time from the
  listing file and scales it to the new model. The time to ask for is the estimate
  times a safety factor that grows with the distance to the reference: 1.5 for a
  reference of the same size and kind; times (size ratio)\ :sup:`0.4` when the
  reference is smaller or larger (2.6 for a reference four times smaller); times
  1.5 more when one is serial and the other parallel.

  .. code-block:: python

      imod_hpc.estimate("P:/project/runs/slice_12", reference="P:/project/runs/slice_11")

* **Without one**: the throughput of the benchmark below. Solver iterations per time
  step differ enormously between models (nonlinear packages, density, solver
  settings), so this is only a rough guide: the time to ask for is the estimate
  times 3.

A short trial on the ``test`` partition (30 minutes at most, starts quickly) is a
cheap way to get a reference run: write the model with its first few stress periods
only and run it there.

Let imod-hpc pick the time, then:

.. code-block:: python

    imod_hpc.submit(simulation, time="auto")                       # rough
    imod_hpc.submit(simulation, time="auto", reference=previous)   # better

or on the command line ``imod-hpc submit <folder> --time auto --reference <folder>``.

How many cores
--------------

A simulation split into partitions runs with one process (core) per partition. More
cores shorten the run, but:

* **going parallel costs core hours.** The time per solver iteration scales almost
  perfectly with the cores, but the parallel solver (PETSc) needs more iterations
  than the serial one (IMS). In the benchmark a parallel run cost about 2.5 times the
  core hours of a serial run (efficiency 0.33 to 0.61), and two cores were slower
  than one. Once parallel, more cores shortened the run at about the same cost.
* **core hours count against you.** Your priority in the queue (fair share) drops
  with the core hours you used recently (half of it is forgotten after 5 days, wiki
  "Responsible Use, Fair Share & Priorities"). An inefficient job slows down your
  next jobs.
* **big jobs wait longer.** A job needs all its cores at once. When the cluster is
  busy, 44vcpu and 60vcpu jobs can wait days, up to a week, and jobs over several
  nodes even longer (wiki "Before you start !"). Smaller jobs fit in sooner.
* **every node starts first.** HAL8 creates compute nodes on demand; starting one
  takes minutes before the job does any work (wiki "Slurm: Run many short jobs in
  ONE Slurm job"; on 2026-12-18 test jobs started 1 to 5 minutes after submission).
  For short runs this start-up outweighs the gain of more cores: a job should do at
  least 10 to 15 minutes of work.

``imod_hpc.advise`` (``imod-hpc estimate`` on the command line) puts this side by side
for 1 to 88 cores: run time, time to ask for, core hours, memory and the queue as it
is now. For example, a model of 19.2 million cells (flow and transport) and 200 time
steps, with the 1.2 million cell benchmark run as reference:

.. code-block:: powershell

    imod-hpc estimate P:\project\runs\big --reference P:\project\runs\small

.. code-block:: text

    19,200,000 active cells x 200 time steps; based on the run in P:\project\runs\small.

    cores  partition     run time     ask for   core h   memory  idle/queued  notes
       1   4vcpu           16.3 h  2-09:00:00     16.3   31.7 GB            -  node chosen for memory: 3 cores idle
       2   16vcpu          20.4 h  4-10:00:00     40.8   53.9 GB            -  not faster than serial; node chosen for memory: 14 cores idle
       4   16vcpu          10.2 h  2-05:00:00     40.8   54.0 GB            -  node chosen for memory: 12 cores idle
       8   16vcpu           5.1 h  1-03:00:00     40.8   54.2 GB            -
      16*  16vcpu           2.6 h  0-13:15:00     40.8   54.6 GB            -
      24   24vcpu           1.7 h  0-09:00:00     40.8   55.0 GB            -
      44   44vcpu          56 min  0-05:00:00     40.8   56.0 GB            -  large node: long waits when busy
      60   60vcpu          41 min  0-03:45:00     40.8   56.8 GB            -  large node: long waits when busy
      88   44vcpu x2       28 min  0-02:30:00     40.8   58.2 GB            -  several nodes: long waits when busy

    Recommended (*): the fewest cores whose time to ask for fits in 24 hours. Fewer cores cost fewer core hours and start sooner; more cores finish sooner once started.
    Split the simulation into 16 partitions to follow the advice (see the user guide, 'Parallel runs').
    Times to ask for include a safety factor: 1.5 for a reference of the same size and kind, more when it is smaller or larger, or serial instead of parallel.

It recommends the fewest cores whose time to ask for fits in a target run time (a
day by default; ``--target <hours>``, ``target_hours=``), at most one node
(``--max-cores``, default 44). Fewer cores cost fewer core hours and fit in sooner;
more only when the run would take too long. Then split the simulation into that
many partitions (see :doc:`user_guide`, "Parallel runs"). A node much larger than
the cores need (for its memory) is flagged: those cores stay idle.

.. note::

   Check the solver settings of a parallel run. In the benchmark, the parallel runs
   with ``SolutionPresetModerate`` did not converge in the first time step, where
   the serial run did; with ``SolutionPresetComplex`` they did.

When a job runs out of time
---------------------------

``job.wait()`` (and therefore ``imod_hpc.run``, ``simulation.run()`` with the hook,
and ``imod-hpc-mf6``) submits a job that ended in ``TIMEOUT`` again, with a longer
time:

1. It reads how far MODFLOW got: the last "Solving: Stress period ... Time step
   ..." in the simulation listing file (``mfsim.lst``, ``mfsim.p0.lst``) or the job
   log.
2. The time of the whole run is the old time divided by the share of time steps
   done; the new time is that times 1.25 (``[wait] resubmit_safety``), and at least
   1.5 times the old time. Without progress, the time doubles.
3. If that exceeds the partition's limit, it stops with advice instead: more
   cores, or split the run in time and chain the parts (:func:`imod_hpc.chain`).
4. Jobs waiting for it (``after=``, :func:`imod_hpc.chain`) now wait for the new
   submission. Waiting for the last job of a chain is enough: a timed-out job
   earlier in the chain is resubmitted too.

At most twice per job (``[wait] resubmit``; 0 turns it off, as does
``job.wait(resubmit=0)``). Each attempt starts from the start, so the time used
before is lost: a good estimate up front is cheaper. Resubmission only happens while
something waits for the job; a job you submitted and left alone is not watched.
Resubmit by hand with ``job.resubmit()`` (optionally ``job.resubmit("2-00:00:00")``).

The benchmark
-------------

imod-hpc's numbers (:mod:`imod_hpc.runtime`) come from runs on HAL8 on 2026-12-18:
the box model of :func:`imod_hpc.testmodel.box` (flow and chloride transport with
TVD advection, cells of 100 x 100 x 10 m, 10 yearly time steps) with
``SolutionPresetComplex`` for both solutions, module ``modflow/6.8.2``. Cells are
grid cells; the model has twice as many (flow and transport). Runs on 1 to 4 cores
ran on ``test`` nodes, on 8 and 16 cores on a 16vcpu node. Iterations: total inner
iterations of both solutions; memory: peak of the job (Slurm MaxRSS).

=========  =====  =========  ==========  ==========
cells      cores  run time   iterations  memory
=========  =====  =========  ==========  ==========
150,000    1      23.8 s
600,000    1      102.8 s    208         1.96 GB
1,200,000  1      242.4 s    340         3.88 GB
1,200,000  2      286.0 s    883         5.60 GB
1,200,000  4      183.3 s    1308        6.05 GB
1,200,000  8      49.8 s     328         6.56 GB
1,200,000  16     34.2 s     523         7.48 GB
4,800,000  16     323.9 s    2130        27.5 GB
=========  =====  =========  ==========  ==========

What follows from it:

* Serial throughput: 126,000 to 99,000 model cell time steps per second, falling
  with the size of the model (throughput ~ cells\ :sup:`-0.11`; with
  ``SolutionPresetModerate`` cells\ :sup:`-0.31`). imod-hpc uses 110,000 at a
  million cells and an exponent of 0.2.
* Parallel: the time per iteration scales almost perfectly, but the parallel solver
  needs 1 to 4 times the iterations of the serial one, without a trend in the number
  of cores. Efficiency 0.33 to 0.61; imod-hpc uses 0.4. Two cores were slower than
  one.
* Memory: about 1.65 kB per model cell serial, 2.8 kB parallel plus 0.05 GB per
  process.
* With ``SolutionPresetModerate`` the parallel runs of the 1.2 million cell model
  did not converge in the first time step; the serial run did.

Checks against runs that were not used for the calibration:

=====================  =====================  ========  ========
run                    reference              estimate  measured
=====================  =====================  ========  ========
1.2 million, serial    600,000, serial        236 s     242 s
1.2 million, 8 cores   1.2 million, 16 cores  68 s      50 s
4.8 million, 16 cores  1.2 million, 16 cores  181 s     324 s
=====================  =====================  ========  ========

Scaling a reference up four times underestimated by a factor 1.8: hence the safety
factor that grows with the size ratio. This is one model; your model may behave
differently. Two runs of your own (for example a short serial and parallel trial on
the ``test`` partition) are the best reference.
