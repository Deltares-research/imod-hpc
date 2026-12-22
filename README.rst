.. image:: imod_hpc/icons/imod-hpc.svg
   :width: 96
   :alt: imod-hpc

imod-hpc
========

Run MODFLOW 6 simulations on a Slurm cluster, from your own Windows laptop: the
Deltares compute facility (HAL8) out of the box, other clusters through settings.

.. code-block:: python

    import imod_hpc

    simulation.write("P:/11200000-project/runs/base")   # iMOD Python, FloPy or any MODFLOW 6 folder
    job = imod_hpc.submit(simulation, time="0-06:00:00")
    job.wait()
    head = simulation.open_head()

imod-hpc writes a Slurm job script next to your simulation, submits it over ssh and
follows the job. The cluster reads and writes the simulation folder on the shared
drive (P: is ``/p`` on HAL8); a folder elsewhere is copied there and back. A
simulation split into partitions runs in parallel by itself. imod-hpc needs only
Python; it works with simulations from iMOD Python, FloPy or any other tool.

Ways to use it: ``submit`` / ``run`` / ``chain`` returning a ``Job`` to follow;
``imod_hpc.enable()`` to make ``Modflow6Simulation.run()`` use the cluster;
``imod-hpc-mf6`` as a stand-in for the mf6 executable (``MODFLOW6_EXECUTABLE``,
FloPy's ``exe_name``); and the ``imod-hpc`` command line (``check``, ``submit``,
``status``, ``cancel``, ...).

Documentation
-------------

The documentation is in ``docs/``:

* ``docs/getting_started.rst``: **your first job on HAL8**, step by step, from
  creating your ssh key to a finished run; no Linux knowledge needed;
* ``docs/user_guide.rst``, ``docs/settings.rst``, ``docs/hal8.rst``,
  ``docs/troubleshooting.rst`` and the API reference.

Build it as a website with ``pixi run docs`` and open
``docs/_build/html/index.html``.

Install
-------

.. code-block:: console

    pip install "imod-hpc @ git+https://github.com/Deltares-research/imod-hpc.git"

Development
-----------

.. code-block:: console

    pixi run tests       # unit tests, with a fake Slurm cluster
    pixi run format
    pixi run lint
    pixi run mypy_lint
    pixi run docs

Tests on the real cluster (a few CPU minutes in the ``test`` partition):

.. code-block:: console

    set IMOD_HPC_TEST_DIR=P:/<project>/imod-hpc-test
    pixi run pytest imod_hpc/tests/test_cluster.py -v

License
-------

Copyright (c) 2026 Deltares. All rights reserved. For internal use within Deltares
only; see ``LICENSE``.
