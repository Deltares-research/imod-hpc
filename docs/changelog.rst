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
