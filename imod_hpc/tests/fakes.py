"""
Fake Slurm cluster and simulation folders for the tests.
"""

import re
from pathlib import Path

from imod_hpc.cluster import Cluster
from imod_hpc.config import Config, load_config

MFSIM_SPLIT = """begin options
end options

begin timing
  tdis6 time_discretization.tdis
end timing

begin models
  gwf6 flow_0/flow_0.nam flow_0
  gwf6 flow_1/flow_1.nam flow_1
  gwt6 t_cl_0/t_cl_0.nam t_cl_0
  gwt6 t_cl_1/t_cl_1.nam t_cl_1
end models

begin exchanges
end exchanges
"""

MFSIM_SERIAL = MFSIM_SPLIT.replace("  gwf6 flow_1/flow_1.nam flow_1\n", "").replace(
    "  gwt6 t_cl_1/t_cl_1.nam t_cl_1\n", ""
)


# sinfo -h -o "%P|%c|%m|%l" on HAL8, 2026-12-18
SINFO = """1vcpu|1|7900|32-00:00:00
4vcpu|4|32140|32-00:00:00
4vcpu_ops|4|32140|32-00:00:00
gpu|64|380000+|32-00:00:00
16vcpu|16|128900|32-00:00:00
24vcpu|24|193410|24-00:00:00
44vcpu|44|354690|24-00:00:00
60vcpu|60|483660|24-00:00:00
test|0|0|30:00
44vcpu_spot|44|354690|5-00:00:00
16vcpu_spot|16|128900|5-00:00:00
"""


# sinfo -h -o "%P|%C" (allocated/idle/other/total cores)
SINFO_CORES = """16vcpu|656/0/0/656
16vcpu|0/0/32/32
4vcpu|88/8/0/96
test|0/0/0/0
"""


class FakeCluster(Cluster):
    """
    Records the commands; sbatch gives job ids, sacct the state of ``states`` (by
    job id) or else ``final_state``, squeue the reason of ``reasons``.
    """

    final_state = "COMPLETED"

    def __init__(self, config: Config | None = None) -> None:
        super().__init__(config if config is not None else load_config())
        self.executor = "ssh"
        self.commands: list[str] = []
        self.next_id = 100
        self.states: dict[str, str] = {}
        self.reasons: dict[str, str] = {}

    def run(self, command: str, check: bool = True, timeout: float | None = 120) -> str:
        self.commands.append(command)
        job = re.search(r"-j (\d+)", command)
        job_id = job.group(1) if job else ""
        if command.startswith("sbatch"):
            self.next_id += 1
            return f"{self.next_id}\n"
        if command.startswith("sacct") and "State" in command:
            return f"{self.states.get(job_id, self.final_state)}\n"
        if command.startswith("squeue") and "%r" in command:
            return self.reasons.get(job_id, "")
        if command.startswith("squeue -h -t PD"):
            return "16vcpu\n16vcpu\n44vcpu\n"
        if command.startswith('sinfo -h -o "%P|%C"'):
            return SINFO_CORES
        if command.startswith("sinfo"):
            return SINFO
        return ""


def write_simulation(folder: Path, text: str = MFSIM_SPLIT) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "mfsim.nam").write_text(text)
    return folder


def flopy_simulation(folder: Path) -> object:
    """A tiny FloPy simulation (1 layer, 3 x 3 cells), written to ``folder``."""
    import flopy

    simulation = flopy.mf6.MFSimulation(
        sim_name="tiny", sim_ws=str(folder), exe_name="mf6"
    )
    flopy.mf6.ModflowTdis(simulation)
    flopy.mf6.ModflowIms(simulation)
    gwf = flopy.mf6.ModflowGwf(simulation, modelname="tiny")
    flopy.mf6.ModflowGwfdis(gwf, nlay=1, nrow=3, ncol=3, top=0.0, botm=-10.0)
    flopy.mf6.ModflowGwfnpf(gwf, k=10.0)
    flopy.mf6.ModflowGwfic(gwf, strt=0.0)
    flopy.mf6.ModflowGwfchd(
        gwf, stress_period_data=[[(0, 0, 0), 1.0], [(0, 2, 2), 0.0]]
    )
    flopy.mf6.ModflowGwfoc(
        gwf, head_filerecord="tiny.hds", saverecord=[("HEAD", "ALL")]
    )
    simulation.write_simulation(silent=True)
    return simulation
