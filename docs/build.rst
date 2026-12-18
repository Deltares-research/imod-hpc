Building models on the cluster
==============================

Building a large model with iMOD Python can take longer than running it: reading
big NetCDF and IDF files, regridding and writing the input are dask computations.
Dask uses every core and much memory, and a laptop has few of both. A node of the
cluster has many more (on HAL8 up to 60 cores and 480 GB of memory), and it reads
and writes the shared drive (P:) directly, without copying over the network.

:func:`imod_hpc.submit_python` runs a Python script, such as your build script, on
a node. The script runs in your project's pixi environment, with the same package
versions as on your laptop. Chain the MODFLOW 6 run after it, and both run without
your laptop:

.. code-block:: python

    import imod_hpc

    build = imod_hpc.submit_python(
        "P:/11200000-project/code/src/build.py",  # your build script
        "P:/11200000-project/runs/base",          # its argument: where to write
        cores=44,
        memory_gb=200,
        time="0-03:00:00",
    )
    run = imod_hpc.submit(
        "P:/11200000-project/runs/base", after=build, ntasks=16, time="1-00:00:00"
    )
    run.wait()   # or close Python: the jobs wait in the queue, not on your laptop

From the command line (options before the script, the script's own arguments
after it):

.. code-block:: console

    imod-hpc python --cores 44 --memory-gb 200 --time 0-03:00:00 src/build.py P:/11200000-project/runs/base

Check the script first
----------------------

:func:`imod_hpc.check_script` (``imod-hpc check-script build.py``) reads the script,
without running it, and reports what would probably fail on the cluster: paths on
drives the cluster cannot see, Windows paths not wrapped in :func:`imod_hpc.path`,
upper/lower case that differs from the files on disk, backslashes, worker processes
started without ``if __name__ == "__main__":``, running MODFLOW, ``input()``,
Windows-only modules. It also says whether the cluster is likely to pay off: a
script without dask, xarray, iMOD Python or xugrid runs on one core, which a node
does not make faster. :func:`imod_hpc.submit_python` runs the check and prints what
it finds, but submits anyway: a check that reads the script can be wrong.

.. code-block:: console

    > imod-hpc check-script src/build.py
    Script check: P:\11200000-project\code\src\build.py
    [FAIL] line 12: 'C:/GISDATA/ahn.tif' is not on a drive the cluster can see (P:/, ...)
    [WARN] line 40: simulation.run(): if this runs MODFLOW, it fails in a Python job ...
    Benefit of the cluster: likely
      - uses imod, xarray, xugrid: work that dask can spread over cores
      - OverlapRegridder: regrids (xugrid)

What the project needs
----------------------

* **A pixi project on the shared drive.** The script belongs to it: imod-hpc looks
  for ``pixi.toml`` (or ``pyproject.toml`` with ``[tool.pixi]``) from the script's
  folder upwards, or takes ``project=``.
* **The Linux platform.** The cluster runs Linux, so the lock file must hold the
  Linux packages. Add the platform once, on your laptop in the project folder:

  .. code-block:: console

      pixi workspace platform add linux-64

  This updates ``pixi.lock``; commit both files. imod-hpc checks this before
  submitting.
* **An up-to-date lock file.** The job installs exactly what ``pixi.lock`` says
  (``--frozen``) and never changes your lock file. After adding a package,
  run ``pixi install`` or ``pixi lock`` on your laptop before the next job.

The first job of a project installs its environment on the cluster. For a large
environment with iMOD Python this takes a few minutes; later jobs reuse it. The
environment goes to your home folder on the cluster (``[python] environments``),
not to the project's ``.pixi`` folder, where your laptop keeps its Windows
environment. Pixi notes this in the log ("Environments found in ... will be
ignored"); that warning is expected.

A script that also runs MODFLOW 6 needs the cluster's MODFLOW module: set ``[python]
modules = ["modflow/6.*"]``. The module's ``mf6`` and ``mpirun`` come first on the
PATH, also when the environment has a ``modflow6`` package of its own: that one is
built without MPI and cannot run a split simulation ("Can not run parallel mode with
this executable: no MPI"). The log says which ``mf6`` the job uses.

Paths in the script
-------------------

On the cluster ``P:/project/data.nc`` is ``/p/project/data.nc``.

* **Arguments** of :func:`imod_hpc.submit_python` that are paths on the shared drive
  are passed as cluster paths. Pass input and output folders as arguments and the
  script works unchanged.
* **Paths written in the script** need :func:`imod_hpc.path`, which gives the path
  as seen from the machine the script runs on: unchanged on your laptop, ``/p/...``
  on the cluster. This needs imod-hpc in the project's environment:

  .. code-block:: console

      pixi add --pypi "imod-hpc @ git+https://github.com/Deltares-research/imod-hpc"

  .. code-block:: python

      import imod_hpc

      layers = imod.idf.open(imod_hpc.path("P:/11200000-project/data/layers/*.idf"))

* **Relative paths** are taken from the folder the job runs in: the project folder,
  or ``folder=``.

Cores and memory
----------------

``cores`` (default 16, ``[python] cores``) are cores on one node: a Python job does
not spread over nodes. The job tells dask how many cores it has
(``DASK_NUM_WORKERS``), so dask's default scheduler uses them all; the environment
variable ``IMOD_HPC_CORES`` holds the same number for your own use.

Building is often limited by memory, not cores. Give ``memory_gb`` and imod-hpc
picks a node with enough memory: HAL8's 16vcpu nodes have 128 GB, 24vcpu 193 GB,
44vcpu 354 GB and 60vcpu 483 GB. If dask fills the memory, the job is killed with
state OUT_OF_MEMORY: ask for more, or use smaller dask chunks.

There is no estimate of a build's time: imod-hpc cannot tell from a script how much
work it does. Time a build of a part of the model, or the first build, and give that
with a margin. A build that runs out of time is resubmitted with twice the time while
you wait for it (``[wait] resubmit``); the script starts again from the start.

The log
-------

The job's log is in the ``.imod-hpc`` folder of the folder the job runs in (the
project folder): ``.imod-hpc/imodhpc_build-<job id>.out``, also as ``job.log()``.
It holds the script's printed output and any traceback. Add ``.imod-hpc/`` to the
project's ``.gitignore``.

When not to use it
------------------

* **Small models.** A job waits in the queue, and the first job installs the
  environment. A build of a few minutes on your laptop is faster there.
* **Interactive work.** The script runs on its own; for exploring data in a
  notebook, use your laptop on a part of the model.
* **Data on C:.** The node only sees the shared drive. Put the input on P:.
