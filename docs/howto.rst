How-tos
=======

Two complete examples, with the scripts in the ``examples`` folder of the
repository. Both build the same model: flow and chloride transport in a coastal
box, with a conductivity field on a fine grid (25 m, standing in for GeoTOP or
REGIS) upscaled to model cells of 100 m with xugrid.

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
