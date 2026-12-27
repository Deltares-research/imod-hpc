Settings
========

imod-hpc works without settings for Deltares HAL8. Settings change that: per user,
per project, per profile or per call.

Where settings come from
------------------------

Later sources override earlier ones, key by key:

1. the built-in defaults (Deltares HAL8);
2. ``~/.imod-hpc.toml`` (``C:\Users\<user>\.imod-hpc.toml``): personal settings,
   such as the staging folder;
3. ``imod-hpc.toml`` in the current folder: project settings, such as time limits;
4. the file named by the environment variable ``IMOD_HPC_CONFIG``;
5. a file given to :func:`imod_hpc.load_config` or ``--config``;
6. the **profile** (see below);
7. arguments of the call: ``submit(..., partition="44vcpu", time="2-00:00:00")``.

``imod-hpc config`` shows the settings in force and the files they came from. The
files are TOML; write paths with forward slashes, ``P:/project``.

All settings
------------

``[cluster]``

=======================  ==============================  ======================================================
setting                  default                         meaning
=======================  ==============================  ======================================================
``host``                 ``hal8.directory.intra``        login node
``user``                 (your Windows login name)       user name on the cluster
``ssh``                  ``ssh``                         ssh program
``ssh_options``          ``BatchMode=yes``, timeout 20s  extra ssh options
``executor``             ``auto``                        ``ssh``, ``local`` (on the cluster itself) or ``auto``
``discover_partitions``  ``true``                        read the partitions from ``sinfo``
``auto_partitions``      ``^\d+vcpu$``                   partitions the automatic choice may use (regex)
=======================  ==============================  ======================================================

``[paths]``

===========  =============================================  ==================================================
setting      default                                        meaning
===========  =============================================  ==================================================
``mounts``   ``P:/`` and ``//storage*.directory.intra/``    local prefix = the same folder on the cluster
             = ``/p/``
``staging``  (empty)                                        folder on the shared drive for models written
                                                            elsewhere; empty: such models are refused
===========  =============================================  ==================================================

A ``*`` in a local prefix of ``mounts`` stands for one part of a path: ``P:`` paths
resolve to the file server that holds the project (``\\storage005.directory.intra``,
``\\storage012.directory.intra``, ...), and all of them are ``/p`` on HAL8.

For a cluster without the shared drive (see "Clusters without the shared drive" in
:doc:`user_guide`):

===============  ===================  ====================================================
setting          default              meaning
===============  ===================  ====================================================
``exchange``     ``shared``           ``shared`` (through ``mounts`` and ``staging``) or
                                      ``ssh`` (send the folder, fetch the results)
``remote_work``  ``$HOME/imod-hpc``   with ``ssh``: folder on the cluster that runs are
                                      sent to; ``$HOME`` and ``$USER`` of the cluster
``keep_remote``  ``false``            with ``ssh``: keep the folder on the cluster after
                                      the results are fetched
===============  ===================  ====================================================

``[job]``

================  ========================  ============================================================
setting           default                   meaning
================  ========================  ============================================================
``partition``     ``auto``                  Slurm partition, or ``auto``
``time``          ``1-00:00:00``            time limit, ``days-hours:minutes:seconds``, or ``auto`` (see :doc:`time`)
``reference``     (empty)                   with ``time = "auto"``: folder of a finished run of a similar model
``memory_gb``     ``0``                     memory the job needs, for the automatic choice
``modules``       ``["modflow/6.*"]``       modules to load; a name with ``*`` loads the newest match
``mf6``           ``mf6``                   the MODFLOW 6 executable after loading the modules
``mpi_launcher``  ``mpirun -np {ntasks}``   command that starts a parallel run
``account``       (empty)                   Slurm ``--account``
``qos``           (empty)                   Slurm ``--qos``
``mail_user``     (empty)                   e-mail for Slurm notifications
``mail_type``     (empty)                   for example ``END,FAIL``
``sbatch_extra``  ``[]``                    extra sbatch arguments, for example ``["--exclusive"]``
``setup``         ``[]``                    extra shell lines in the job before the run
``job_name``      (empty)                   job name; default ``imodhpc_<folder>``
================  ========================  ============================================================

``[python]``: Python jobs (:func:`imod_hpc.submit_python`, see :doc:`build`)

================  ============================  ============================================================
setting           default                       meaning
================  ============================  ============================================================
``pixi``          ``pixi``                      the pixi command on the cluster
``environments``  ``$HOME/.imod-hpc/envs``      where the cluster installs project environments
``cores``         ``16``                        default cores of a Python job (on one node)
``modules``       ``[]``                        modules to load, for example ``["gdal/*"]``
================  ============================  ============================================================

``[wait]``

=======================  ========  ==============================================
setting                  default   meaning
=======================  ========  ==============================================
``poll_seconds``         ``30``    seconds between status checks while waiting
``cancel_on_interrupt``  ``true``  Ctrl-C while waiting cancels the job
``resubmit``             ``2``     resubmit a job killed at its time limit at most this often (0: never)
``resubmit_safety``      ``1.25``  longer time = extrapolated run time times this
=======================  ========  ==============================================

``[partitions]`` (optional) replaces the partition table, for a cluster whose
partitions cannot be read with ``sinfo``:

.. code-block:: toml

    [partitions.small]
    cores = 8
    memory_gb = 64
    max_days = 7

Profiles
--------

A profile is a named set of settings. ``hal8`` (default) and ``hal9`` (the AlmaLinux
9 login node of the same cluster) are built in. Add your own in a settings file;
choose with ``profile = "..."`` in a file, ``IMOD_HPC_PROFILE``, ``--profile`` or
``load_config(profile=...)``.

.. code-block:: toml

    profile = "hal8"

    [profiles.azure-vm.cluster]
    host = "10.1.2.3"
    user = "azureuser"

    [profiles.azure-vm.job]
    modules = []
    mf6 = "/opt/modflow/bin/mf6"

Example
-------

``~/.imod-hpc.toml``:

.. code-block:: toml

    [paths]
    staging = "P:/11200000-my-project/imod-hpc-runs"

    [job]
    time = "0-12:00:00"
    mail_user = "first.last@deltares.nl"
    mail_type = "END,FAIL"
