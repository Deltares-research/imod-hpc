Changelog
=========

0.1.0 (unreleased)
------------------

First version, tested on the Deltares compute facility (HAL8) on 2026-12-18.

* Submit and follow MODFLOW 6 simulations (iMOD Python, FloPy or any folder with
  ``mfsim.nam``): :func:`imod_hpc.submit`, :func:`imod_hpc.run`,
  :func:`imod_hpc.chain`; other work with :func:`imod_hpc.submit_command` and
  :func:`imod_hpc.submit_script`.
* ``Modflow6Simulation.run()`` on the cluster (:func:`imod_hpc.enable`,
  :func:`imod_hpc.use_hpc`) and the stand-in executable ``imod-hpc-mf6``.
* Parallel runs of split simulations with ``mpirun`` (``srun`` cannot start the
  OpenMPI of the HAL8 MODFLOW module).
* Files through the shared drive, or staged and copied back.
* Partitions read from ``sinfo``, module patterns resolved on the compute node, time
  limits checked before submission.
* Profiles (``hal8``, ``hal9``, your own) and a health check (``imod-hpc check``).
* Command line ``imod-hpc``.
* Run time estimate and advice on the number of cores (:func:`imod_hpc.estimate`,
  :func:`imod_hpc.advise`, ``imod-hpc estimate``, ``time="auto"``), calibrated on
  HAL8 or on a reference run.
* Jobs that run out of time are resubmitted with a longer time, from how far they
  got (``[wait] resubmit``); jobs waiting for them follow.
* Python jobs: run a script, such as a model build, on a node in the project's pixi
  environment (:func:`imod_hpc.submit_python`, ``imod-hpc python``), with
  :func:`imod_hpc.path` for paths in the script; chain the MODFLOW 6 run after it
  (:func:`imod_hpc.submit` accepts a folder the build will write). The health check
  looks for pixi on the cluster.
* Script check before a Python job (:func:`imod_hpc.check_script`,
  ``imod-hpc check-script``): what may fail on the cluster, and whether it pays off.
* Waiting for a job whose dependency failed stops: the job is cancelled and
  :class:`imod_hpc.JobFailed` names the failed job (it used to wait forever).
* Follow jobs: ``imod-hpc status <job id>`` and :meth:`imod_hpc.Job.status` show
  why a job waits and when it is expected to start, the time used, how many time
  steps of a MODFLOW run are done and about how long it still takes, and the end of
  the log; ``imod-hpc log <job id> --follow``, :meth:`imod_hpc.Job.follow` and
  ``wait(follow=True)`` print the log as it grows; ``wait()`` prints the progress;
  :meth:`imod_hpc.Job.from_id` picks up a job of an earlier session.
* Watch your jobs on a screen that refreshes: ``imod-hpc watch``, in a window of
  its own with ``--window`` or ``scripts\imod-hpc-watch.bat``
  (:func:`imod_hpc.watch.watch`). A job that failed shows the end of its log.
  Press C to clear the jobs that are over and the changes. A cluster that does not
  answer for a while no longer stops ``watch``, nor ``wait()``: they try again at
  the next refresh. ``imod-hpc watch --shortcut`` puts a shortcut with its own
  icon on the desktop. The watch window shows that icon in the taskbar (it opens
  in the classic console for that, not in Windows Terminal). The icon is also the
  logo of the documentation and the repository.
* Progress: the time used is also given as a share of the time limit (the progress
  of jobs that are no MODFLOW 6 run); a MODFLOW 6 run that will not finish within
  its time limit at its pace so far says so.
* Logs are also found in the ``.imod-hpc`` folder of a job, and else where Slurm
  says the job writes it.
* Python jobs: the ``mf6`` and ``mpirun`` of the loaded modules are no longer hidden
  by those of the pixi environment (a ``modflow6`` package without MPI made parallel
  runs fail).
* Roadmap: SURF Snellius, Azure and other clusters (:doc:`roadmap`).
* ``[paths] mounts``: ``*`` in a local prefix stands for one part of a path. The default
  ``//storage*.directory.intra/`` = ``/p/`` covers every file server of the P: drive
  (projects resolve to storage005, storage012, ...), not only storage005.
* Clusters without the shared drive: ``[paths] exchange = "ssh"`` sends the folder
  over ssh to ``[paths] remote_work`` / project / folder, reads log and progress
  over ssh while the job runs, and fetches the files the job wrote when it is over
  (:mod:`imod_hpc.exchange`, ``imod-hpc fetch``). Several clusters in one project,
  one profile each. Records of submitted jobs, by cluster and job id
  (:mod:`imod_hpc.records`), let ``from_id``, ``status``, ``log``, ``watch`` and
  ``fetch`` find a job of an earlier session. Roadmap: design for several clusters
  and Snakemake workflows.
