imod-hpc
========

Run MODFLOW 6 simulations on a Slurm cluster, from your own Windows laptop: the
Deltares compute facility (HAL8) out of the box, other clusters through settings.

.. code-block:: python

    import imod_hpc

    simulation.write("P:/11200000-project/runs/base")
    job = imod_hpc.submit(simulation, time="0-06:00:00")
    job.wait()
    head = simulation.open_head()

imod-hpc writes a Slurm job script next to your simulation, submits it over ssh and
follows the job. It works with simulations made with iMOD Python, FloPy or any other
tool that writes MODFLOW 6 input: all it needs is the folder with ``mfsim.nam``. A
simulation split into partitions runs in parallel by itself. A large model can also
be *built* on the cluster: see :doc:`build`.

New to the cluster? Start with :doc:`getting_started`: from creating your ssh key to
your first finished job, step by step.

.. toctree::
   :maxdepth: 2

   getting_started
   user_guide
   time
   build
   howto
   settings
   hal8
   troubleshooting
   roadmap
   api
   changelog
