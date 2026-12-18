from pathlib import Path

import pytest

from imod_hpc import cli, jobs
from imod_hpc.tests.fakes import FakeCluster


@pytest.fixture
def shared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A folder that plays the shared drive, mounted as /share on the cluster."""
    share = tmp_path / "share"
    share.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "test.toml"
    config.write_text(
        f'[paths]\nmounts = {{"{share.as_posix()}/" = "/share/"}}\n'
        f'staging = "{(share / "staging").as_posix()}"\n'
        "[wait]\npoll_seconds = 0.01\n"
    )
    monkeypatch.setenv("IMOD_HPC_CONFIG", str(config))
    monkeypatch.setattr(jobs, "Cluster", FakeCluster)
    monkeypatch.setattr(cli, "Cluster", FakeCluster)
    FakeCluster.final_state = "COMPLETED"
    return share
