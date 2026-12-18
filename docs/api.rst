API reference
=============

.. currentmodule:: imod_hpc

Submitting and following jobs
-----------------------------

.. autosummary::
   :toctree: generated/

   submit
   run
   chain
   submit_command
   submit_script
   dependency
   Job
   JobFailed

Running ``Modflow6Simulation.run()`` on the cluster
---------------------------------------------------

.. autosummary::
   :toctree: generated/

   enable
   disable
   use_hpc
   is_enabled

Cluster and settings
--------------------

.. autosummary::
   :toctree: generated/

   Cluster
   SlurmError
   Config
   load_config
   config.list_profiles

Partitions and paths
--------------------

.. autosummary::
   :toctree: generated/

   Partition
   Placement
   choose
   place
   partitions.parse_sinfo
   partitions.check_time
   to_remote
   to_local

Health check and test model
---------------------------

.. autosummary::
   :toctree: generated/

   health.check
   health.Result
   testmodel.box
   testmodel.split

Lower level
-----------

.. autosummary::
   :toctree: generated/

   mf6.directory_of
   mf6.models
   mf6.n_processes
   jobscript.render
   jobscript.module_lines
   jobscript.mf6_commands
   jobs.prepare_folder
   jobs.remove_tree
