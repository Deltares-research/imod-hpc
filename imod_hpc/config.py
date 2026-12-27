"""
Settings for imod-hpc: the cluster, the shared drive and the job defaults.

Settings are read in this order, later files overriding earlier ones key by key:

1. the built-in defaults for the Deltares compute facility (HAL8);
2. ``~/.imod-hpc.toml``: personal settings, such as the user name and the staging
   directory;
3. ``imod-hpc.toml`` in the current directory: project settings, such as the
   partition, time limit and modules;
4. the file named by the environment variable ``IMOD_HPC_CONFIG``;
5. the file given to :func:`load_config`;
6. the profile: a named set of overrides, see :data:`PROFILES`;
7. the keyword arguments of :func:`load_config`.

A profile is chosen with ``load_config(profile=...)``, the environment variable
``IMOD_HPC_PROFILE`` or ``profile = "..."`` in a settings file. Profiles are tables
``[profiles.<name>]`` with the same sections as the settings, for example::

    profile = "hal8"

    [profiles.azure-vm.cluster]
    host = "10.1.2.3"
"""

import copy
import getpass
import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULTS: dict[str, Any] = {
    "cluster": {
        "host": "hal8.directory.intra",
        "user": "",  # empty: the local login name
        "ssh": "ssh",
        "ssh_options": ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20"],
        # "auto": run Slurm commands locally if sbatch is on PATH (on the cluster),
        # otherwise over ssh.
        "executor": "auto",
        # Read the partitions from sinfo, instead of the built-in table only.
        "discover_partitions": True,
        # Partitions the "auto" choice may use (regular expression on the name).
        "auto_partitions": "^\\d+vcpu$",
    },
    "paths": {
        # local prefix -> the same folder on the cluster; P: is /p on HAL8. Windows
        # resolves P: paths to the file server of the project (storage005, storage012,
        # ...), all /p on HAL8; "*" in a local prefix is one part of a path.
        "mounts": {"P:/": "/p/", "//storage*.directory.intra/": "/p/"},
        # Folder inside a mount that simulations outside a mount are copied to
        # before a run. Empty: such simulations are refused.
        "staging": "",
        # How files reach the cluster: "shared" (through the mounts and the
        # staging folder) or "ssh" (sent over the ssh connection, the results
        # fetched when the job is over), for a cluster without the shared drive.
        "exchange": "shared",
        # With exchange "ssh": the folder on the cluster that runs are sent to,
        # as <remote_work>/<project>/<folder in the project>. $HOME and $USER
        # are those on the cluster.
        "remote_work": "$HOME/imod-hpc",
        # With exchange "ssh": keep the folder on the cluster after the results
        # are fetched.
        "keep_remote": False,
    },
    "job": {
        "partition": "auto",  # or the name of a partition
        # Slurm --time: the job is killed when it runs out. "auto": estimated from
        # the model (imod_hpc.estimate), better with a reference run.
        "time": "1-00:00:00",
        "reference": "",  # with time "auto": folder of a finished similar run
        "memory_gb": 0,  # 0: no requirement beyond what the cores bring
        # Modules to load. A name with * or ? is a pattern: the job loads the
        # newest matching module available on the compute node (and logs which),
        # so a rebuild under a new name does not break the job. Use the full name
        # to pin a version.
        "modules": ["modflow/6.*"],
        "mf6": "mf6",  # executable on the cluster, after loading the modules
        # Command that starts the MPI processes of a parallel run; {ntasks} is
        # filled in. On HAL8 the OpenMPI of the MODFLOW module lacks Slurm PMI
        # support, so "srun" cannot start it: OpenMPI's mpirun reads the Slurm
        # allocation itself (tested 2026-12-18).
        "mpi_launcher": "mpirun -np {ntasks}",
        "account": "",
        "qos": "",
        "mail_user": "",
        "mail_type": "",  # for example "END,FAIL"
        "sbatch_extra": [],  # extra sbatch arguments, for example ["--exclusive"]
        "setup": [],  # extra shell lines before the run
        "job_name": "",  # empty: imodhpc_<folder name>
    },
    "python": {
        # Python jobs (imod_hpc.submit_python) run in the pixi environment of the
        # project, installed on the cluster from its pixi.lock.
        "pixi": "pixi",  # the pixi command on the cluster
        # Where the cluster installs the environments: outside the project, so
        # they do not mix with the environment of the workstation in .pixi/.
        # $HOME is the home folder on the cluster.
        "environments": "$HOME/.imod-hpc/envs",
        "cores": 16,  # default cores of a Python job: one 16vcpu node
        "modules": [],  # modules to load, for example ["gdal/*"]
    },
    "wait": {
        "poll_seconds": 30,
        "cancel_on_interrupt": True,  # Ctrl-C while waiting cancels the job
        # A job killed at its time limit is submitted again with a longer time, at
        # most this many times (0: never). MODFLOW 6 starts again from the start.
        "resubmit": 2,
        # The longer time: the time the whole run would take, extrapolated from
        # the share of the time steps done, times this factor.
        "resubmit_safety": 1.25,
    },
}

# Built-in profiles: overrides of DEFAULTS. Settings files can add or extend them.
PROFILES: dict[str, dict[str, Any]] = {
    # Deltares compute facility, login node with AlmaLinux 8 (the defaults).
    "hal8": {},
    # The same cluster, login node with AlmaLinux 9 (v-slurmsub002). On 2026-12-18
    # its own module tree had no MODFLOW module yet; jobs run on the same nodes.
    "hal9": {"cluster": {"host": "hal9.directory.intra"}},
}
DEFAULT_PROFILE = "hal8"


def _merge(base: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    for key, value in new.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _merge(base[key], value)
        else:
            base[key] = value
    return base


@dataclass
class Config:
    """
    Settings of imod-hpc, as nested dictionaries per section.

    Use :func:`load_config` to create one from the settings files.

    Parameters
    ----------
    data : dict
        Sections "cluster", "paths", "job", "python" and "wait", and optionally
        "partitions". Defaults to :data:`DEFAULTS`.
    sources : list of str
        The settings files that were read.
    """

    data: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULTS))
    sources: list[str] = field(default_factory=list)
    profile: str = DEFAULT_PROFILE

    @property
    def cluster(self) -> dict[str, Any]:
        return self.data["cluster"]

    @property
    def paths(self) -> dict[str, Any]:
        return self.data["paths"]

    @property
    def job(self) -> dict[str, Any]:
        return self.data["job"]

    @property
    def wait(self) -> dict[str, Any]:
        return self.data["wait"]

    @property
    def python(self) -> dict[str, Any]:
        return self.data["python"]

    @property
    def user(self) -> str:
        """User name on the cluster."""
        return self.cluster.get("user") or getpass.getuser()

    def updated(self, **settings: Any) -> "Config":
        """
        Return a copy with settings replaced.

        Parameters
        ----------
        **settings
            Keys of the "job" or "wait" section (``partition="44vcpu"``,
            ``time="2-00:00:00"``, ``poll_seconds=60``), or of any section as
            ``section__key`` (``cluster__host="hal9.directory.intra"``). None
            leaves a setting unchanged.

        Returns
        -------
        Config
        """
        new = Config(copy.deepcopy(self.data), list(self.sources), self.profile)
        for key, value in settings.items():
            if value is None:
                continue
            if "__" in key:
                section, sub = key.split("__", 1)
                new.data.setdefault(section, {})[sub] = value
            elif key in new.data["job"]:
                new.data["job"][key] = value
            elif key in new.data["wait"]:
                new.data["wait"][key] = value
            else:
                raise KeyError(f"Unknown setting: {key!r}")
        return new


def _read_toml(path: Path) -> dict[str, Any]:
    # utf-8-sig: Windows PowerShell 5.1 writes UTF-8 files with a byte order mark.
    return tomllib.loads(path.read_text(encoding="utf-8-sig"))


def config_files() -> list[Path]:
    """The settings files that are read, if they exist, in order."""
    files = [Path.home() / ".imod-hpc.toml", Path.cwd() / "imod-hpc.toml"]
    env = os.environ.get("IMOD_HPC_CONFIG")
    if env:
        files.append(Path(env))
    return files


def load_config(
    path: str | Path | None = None, profile: str | None = None, **settings: Any
) -> Config:
    """
    Read the settings.

    Parameters
    ----------
    path : str or Path, optional
        Settings file read after the default files.
    profile : str, optional
        Profile to apply; defaults to ``IMOD_HPC_PROFILE``, then the ``profile``
        setting, then "hal8".
    **settings
        Settings that override the files, see :meth:`Config.updated`.

    Returns
    -------
    Config
    """
    data = copy.deepcopy(DEFAULTS)
    sources = []
    files = config_files()
    if path is not None:
        if not Path(path).is_file():
            raise FileNotFoundError(f"Settings file not found: {path}")
        files.append(Path(path))
    for file in files:
        if file.is_file():
            _merge(data, _read_toml(file))
            sources.append(str(file))

    profiles = copy.deepcopy(PROFILES)
    _merge(profiles, data.pop("profiles", {}))
    name = (
        profile
        or os.environ.get("IMOD_HPC_PROFILE")
        or data.pop("profile", None)
        or DEFAULT_PROFILE
    )
    data.pop("profile", None)
    if name not in profiles:
        raise KeyError(
            f"Unknown profile {name!r}; known: {', '.join(sorted(profiles))}"
        )
    _merge(data, profiles[name])
    return Config(data, sources, name).updated(**settings)


def list_profiles(path: str | Path | None = None) -> list[str]:
    """Return the names of the built-in profiles and those in the settings files."""
    names = set(PROFILES)
    files = config_files() + ([Path(path)] if path else [])
    for file in files:
        if file.is_file():
            names |= set(_read_toml(file).get("profiles", {}))
    return sorted(names)
