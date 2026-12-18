Troubleshooting
===============

Start with the health check; it tells you which part fails:

.. code-block:: powershell

    imod-hpc check --submit

Connection
----------

**"Permission denied (publickey,gssapi-keyex,gssapi-with-mic,password)"**
    Your key is not on the cluster, or SSH does not use it. Check that
    ``C:\Users\<user>\.ssh\id_ed25519`` exists and repeat steps 3 and 4 of
    :doc:`getting_started`. Check the user name: ``imod-hpc config`` shows it.

**"Host key verification failed"**
    The first connection to a host must be confirmed once. Run
    ``ssh <user>@hal8.directory.intra hostname`` and answer ``yes``.

**"Could not resolve hostname" or a time-out**
    You are not on the Deltares network: connect the VPN.

**A passphrase on your key**
    imod-hpc cannot type it. Start the ssh-agent once (may need administrator
    rights) and add the key:

    .. code-block:: powershell

        Get-Service ssh-agent | Set-Service -StartupType Automatic
        Start-Service ssh-agent
        ssh-add

**"WARNING: connection is not using a post-quantum key exchange algorithm"**
    A notice from newer SSH versions about the server; it does not stop anything.

Submitting
----------

**"... is not on a drive the cluster can see"**
    The model is not on P:. Write it to a folder on P:, or set ``[paths] staging``
    (see :doc:`settings`) so imod-hpc copies it there.

**"No mfsim.nam in ..."**
    The simulation was not written yet: call ``simulation.write(folder)`` (iMOD
    Python) or ``simulation.write_simulation()`` (FloPy) first.

**"time ... exceeds the limit of partition ..."**
    Shorten ``time`` or choose a partition with a longer limit (see :doc:`hal8`).

**"Partition '...' does not exist"**
    The partition was renamed or removed; the message lists the available ones.

The job fails
-------------

Read the job log: ``job.log()``, or the file ``imodhpc_<folder>-<job id>.out`` in the
model folder.

**"no module matches 'modflow/6.*'"**
    The MODFLOW module was renamed or removed; the log lists what is available. Set
    ``[job] modules`` to one of those.

**"OMPI was not built with SLURM's PMI support" / "An error occurred in MPI_Init"**
    A parallel run was started with ``srun``. Set ``[job] mpi_launcher`` back to
    ``mpirun -np {ntasks}``.

**"MODFLOW 6 did not terminate normally"**
    MODFLOW itself stopped: see ``mfsim.lst`` (or ``mfsim.p0.lst`` for a parallel
    run) in the model folder, as for a local run.

**State TIMEOUT**
    The job ran out of ``time``. Give more time.

**State OUT_OF_MEMORY**
    Give ``memory_gb``, or a partition with more memory per node.

**The job stays PENDING**
    The cluster is busy, or a node is being started (minutes). ``imod-hpc status
    <job id>`` shows the reason and Slurm's expected start; ``imod-hpc status`` the
    reason of all your jobs in the last column. ``Priority`` (others are ahead) and
    ``Resources`` (first in line, waiting for free nodes) are explained in
    :doc:`howto`, "Why a job waits". ``(Dependency)`` means it waits for the job
    it was chained to.

Other
-----

**Ctrl-C while waiting cancels my job**
    That is the default. Set ``[wait] cancel_on_interrupt = false`` to keep the job
    running; follow it later with ``imod-hpc status <job id>``.

**The log stays empty, or grows in bursts**
    Programs write their output to a file in blocks. MODFLOW's progress is read from
    ``mfsim.lst`` as well, which MODFLOW writes as it goes. In a Python job, use
    ``print(..., flush=True)``, or ``python -u``.

**Empty folders left in the staging folder**
    A failed or interrupted staged run leaves its copy there. Remove it by hand.
