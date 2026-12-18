Your first job on HAL8
======================

This guide takes you from nothing to a finished MODFLOW 6 run on the Deltares compute
facility (HAL8), working from your Windows laptop. You do not need to know Linux:
every command is given, and you type them in PowerShell on your own laptop. Plan on
half an hour, most of it waiting for the first job.

.. contents:: Steps
   :local:
   :depth: 1

What you need
-------------

* A Deltares account, and your laptop **in the office or on the Deltares VPN**.
* A **project folder on the P: drive** where you may write, for example
  ``P:\11200000-my-project``. The cluster reads and writes your model there.
* **Python** with pip, for example through pixi, Miniforge or the Python you already
  use for iMOD Python or FloPy.
* **Git** (needed to install imod-hpc from GitHub), and access to the GitHub
  organisation Deltares-research.

A few words you will meet
-------------------------

Cluster
    Many computers (*nodes*) that share the work of all users. HAL8 has about 4000
    cores.
Login node
    The cluster's front door (``hal8.directory.intra``). You only hand in work
    there; nothing is computed on it.
Job
    A piece of work for the cluster: here, one MODFLOW run. A job waits in a queue
    until a node is free, then runs.
Slurm
    The program that keeps the queue and hands out the nodes.
Partition
    A group of nodes of the same size, for example ``4vcpu`` (4 cores, 32 GB) or
    ``44vcpu`` (44 cores, 355 GB). imod-hpc chooses one for you.
SSH
    The secure connection from your laptop to the login node. imod-hpc uses it to
    hand in jobs and ask about them.
SSH key
    A pair of files that lets SSH log you in without your password. The *private*
    key stays on your laptop; the *public* key goes to the cluster.

Step 1: open PowerShell
-----------------------

Press the Windows key, type ``PowerShell`` and press Enter. A window with a blue or
black background opens: this is where you type the commands of this guide. Paste a
command with right-click or Ctrl+V and run it with Enter.

Check that SSH is installed (it is part of Windows 10 and 11):

.. code-block:: powershell

    ssh -V

You should see something like ``OpenSSH_for_Windows_9.5``. If you get "not
recognized", install it: Windows Settings > System > Optional features > Add a
feature > "OpenSSH Client".

Your user name on the cluster is your short Windows login name. Show it with:

.. code-block:: powershell

    $env:USERNAME

In the commands below, replace ``<user>`` by this name.

Step 2: create your SSH key
---------------------------

.. code-block:: powershell

    ssh-keygen -t ed25519

It asks three questions. Press **Enter** at each:

1. "Enter file in which to save the key": the default
   (``C:\Users\<user>\.ssh\id_ed25519``) is right.
2. "Enter passphrase": leave it empty. (A passphrase is safer, but then you need
   the ssh-agent, see :doc:`troubleshooting`.)
3. "Enter same passphrase again": Enter again.

This creates two files in ``C:\Users\<user>\.ssh\``: ``id_ed25519`` (private: never
share it) and ``id_ed25519.pub`` (public: safe to share). Ed25519 is the type of
key, the current recommended choice.

Step 3: put your public key on the cluster
------------------------------------------

Paste this as **one line**, with your user name in place of ``<user>``:

.. code-block:: powershell

    type $env:USERPROFILE\.ssh\id_ed25519.pub | ssh <user>@hal8.directory.intra "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys && chmod 700 ~/.ssh && chmod 600 ~/.ssh/authorized_keys"

* The first time, SSH asks "Are you sure you want to continue connecting
  (yes/no/[fingerprint])?". Type ``yes`` and Enter.
* At ``password:`` type your Deltares (Windows) password. Nothing appears while
  you type; that is normal. Press Enter.
* No output means it worked. You may see a warning about "post-quantum key
  exchange": you can ignore it.

You do this once. A new laptop needs steps 2 and 3 again.

Step 4: test the connection
---------------------------

.. code-block:: powershell

    ssh -o BatchMode=yes <user>@hal8.directory.intra hostname

This must print a name like ``v-slurmsub001.directory.intra`` **without asking
for a password**. If it says "Permission denied", see :doc:`troubleshooting`.

Step 5: install imod-hpc
------------------------

In the Python environment you use for your models:

* with **pip** (Miniforge, conda, venv):

  .. code-block:: powershell

      pip install "imod-hpc @ git+https://github.com/Deltares-research/imod-hpc.git"

* with **pixi**, in your project folder:

  .. code-block:: powershell

      pixi add --pypi "imod-hpc @ git+https://github.com/Deltares-research/imod-hpc.git"

Check it (with pixi, put ``pixi run`` in front of the command):

.. code-block:: powershell

    imod-hpc --version

imod-hpc itself needs nothing but Python. To build models you use iMOD Python or
FloPy as before.

Step 6: tell imod-hpc where to work
-----------------------------------

imod-hpc works without settings. One is useful from the start: a **staging folder**
on P:, where models written elsewhere (for example on your C: drive) are copied to
before a run. Create the settings file ``.imod-hpc.toml`` in your home folder with
this command (one line; use your own project folder):

.. code-block:: powershell

    Set-Content -Path $env:USERPROFILE\.imod-hpc.toml -Encoding utf8 -Value "[paths]`nstaging = 'P:/11200000-my-project/imod-hpc-runs'"

Use forward slashes ``/`` in the path. See :doc:`settings` for everything else you
can set.

Step 7: run the health check
----------------------------

.. code-block:: powershell

    imod-hpc check

Every line should start with ``[PASS]`` (or ``[SKIP]``). It checks your settings,
the login, the queue and its partitions, the MODFLOW module and whether the cluster
can see your folder on P:. To also run a tiny MODFLOW job (needs iMOD Python, and a
few minutes of waiting):

.. code-block:: powershell

    imod-hpc check --submit

Step 8: submit your first job
-----------------------------

**With iMOD Python**, in a Python script or notebook. The test model of imod-hpc
gets you started; replace it by your own simulation later:

.. code-block:: python

    import imod_hpc
    from imod_hpc.testmodel import box

    simulation = box()  # your own: any Modflow6Simulation
    simulation.write("P:/11200000-my-project/first-run")  # on P:, so the cluster sees it

    job = imod_hpc.submit(simulation, partition="test", time="0-00:10:00")
    print(job.id, job.state())  # PENDING: waiting for a node
    job.wait()  # prints the state as it changes; returns when the job is done

    head = simulation.open_head()  # read the results as usual

**With FloPy**, after ``simulation.write_simulation()``:

.. code-block:: python

    import imod_hpc

    job = imod_hpc.submit(simulation, partition="test", time="0-00:10:00")
    job.wait()

**Without Python**, any folder with a written MODFLOW 6 model (``mfsim.nam``):

.. code-block:: powershell

    imod-hpc submit P:\11200000-my-project\my-model --partition test --time 0-00:10:00 --wait

The ``test`` partition is meant for trying out: jobs there start quickly but may run
at most 30 minutes. For real runs leave ``partition`` out (imod-hpc chooses).

.. important::

   ``time`` is a hard limit: when it runs out, the job is killed, finished or not.
   Ask for your best conservative estimate, not much more (a longer time can make
   the job wait longer). ``imod-hpc estimate <folder>`` estimates it for you, and
   ``time="auto"`` uses that estimate. See :doc:`time`.

Step 9: follow your job
-----------------------

* ``imod-hpc status <job id>``, or ``print(job.status())`` in Python: PENDING
  (waiting: why, and Slurm's expected start), RUNNING, COMPLETED or FAILED; the time
  used of the time limit; how many time steps of the MODFLOW run are done, and
  about how long it still takes; the last lines of the job log.
* ``imod-hpc status``: all your jobs in the queue.
* ``imod-hpc watch --window`` (or double-click ``scripts\imod-hpc-watch.bat`` of the
  repository): a window that refreshes every ``[wait] poll_seconds``, with why each
  pending job waits and when it is expected to start, and the progress and last
  log line of each running job.
* The job log ``imodhpc_<folder>-<job id>.out`` in the model folder: what the job
  printed, including the MODFLOW output. ``job.log()`` shows its last lines,
  ``imod-hpc log <job id> --follow`` (or ``job.follow()``) prints it as it grows.
* ``job.wait()`` prints the progress of a MODFLOW run, each whole percent;
  ``job.wait(follow=True)`` or ``--follow`` prints the log instead.
* The Slurm overview page of the facility, ``https://hpcjobs.directory.intra``, shows
  all nodes and jobs.
* Stop a job with ``job.cancel()`` or ``imod-hpc cancel <job id>``.

The first job may wait a few minutes: nodes are started when they are needed.

What next
---------

* :doc:`user_guide`: many runs at once or one after another, parallel runs, keeping
  ``simulation.run()``, other work on the cluster.
* :doc:`time`: how much time and how many cores to ask for; what happens when a
  job runs out of time.
* :doc:`hal8`: good practice on HAL8, fair use.
* :doc:`troubleshooting` when something goes wrong.
