from pathlib import Path, PurePosixPath

import pytest

from imod_hpc import jobscript, mf6
from imod_hpc.config import load_config
from imod_hpc.partitions import Placement, choose, place, time_in_days
from imod_hpc.paths import to_local, to_remote
from imod_hpc.tests.fakes import MFSIM_SERIAL, write_simulation


def test_to_remote_windows_drive():
    mounts = {"P:/": "/p/"}
    assert to_remote("P:\\11200000-x\\run 1", mounts) == PurePosixPath(
        "/p/11200000-x/run 1"
    )
    assert to_remote("p:/11200000-x", mounts) == PurePosixPath("/p/11200000-x")
    assert to_remote("C:/data/run", mounts) is None


def test_to_remote_nested_mount_wins():
    mounts = {"/data/": "/a/", "/data/sub/": "/b/"}
    assert to_remote("/data/sub/x", mounts) == PurePosixPath("/b/x")
    assert to_remote("/data/x", mounts) == PurePosixPath("/a/x")


def test_to_local():
    assert to_local("/p/project/run", {"P:/": "/p/"}) == Path("P:/project/run")
    assert to_local("/u/someone", {"P:/": "/p/"}) is None
    # two local names of one share: the drive letter wins
    both = {"//server.intra/": "/p/", "P:/": "/p/"}
    assert to_local("/p/project/run", both) == Path("P:/project/run")


@pytest.mark.parametrize(
    "time, days",
    [
        ("30", 30 / 1440),
        ("10:00", 10 / 1440),
        ("01:30:00", 1.5 / 24),
        ("2-00:00:00", 2.0),
        ("1-12", 1.5),
    ],
)
def test_time_in_days(time, days):
    assert time_in_days(time) == pytest.approx(days)


def test_choose():
    assert choose(1) == Placement("1vcpu", 1, 1)
    assert choose(3) == Placement("4vcpu", 1, 3)
    assert choose(1, memory_gb=100) == Placement("16vcpu", 1, 1)
    assert choose(44) == Placement("44vcpu", 1, 44)
    assert choose(50) == Placement("60vcpu", 1, 50)
    assert choose(100) == Placement("44vcpu", 3, 100)


def test_place_named():
    assert place(8, "4vcpu") == Placement("4vcpu", 2, 8)
    assert place(2, "test") == Placement("test", 1, 2)


def test_n_processes(tmp_path):
    split = write_simulation(tmp_path / "split")
    serial = write_simulation(tmp_path / "serial", MFSIM_SERIAL)
    assert mf6.n_processes(split) == 2
    assert mf6.n_processes(serial) == 1
    assert [m[0] for m in mf6.models(split)] == ["gwf6", "gwf6", "gwt6", "gwt6"]


def test_render_mf6_parallel():
    job = load_config().updated(account="11200000", sbatch_extra=["--exclusive"]).job
    text = jobscript.render(
        "my run",
        Placement("44vcpu", 1, 8),
        "0-02:00:00",
        "log-%j.out",
        job,
        jobscript.mf6_commands("mf6", 8, job["mpi_launcher"]),
    )
    assert text.startswith("#!/bin/bash\n")
    assert "\r" not in text
    assert "#SBATCH --job-name=my_run" in text
    assert "#SBATCH --ntasks=8" in text
    assert "#SBATCH --account=11200000" in text
    assert "#SBATCH --exclusive" in text
    assert "imodhpc_load 'modflow/6.*'" in text
    assert "mpirun -np 8 mf6 -p" in text


def test_render_serial_has_no_p():
    job = load_config().job
    text = jobscript.render(
        "r",
        Placement("1vcpu", 1, 1),
        "10:00",
        "l",
        job,
        jobscript.mf6_commands("mf6", 1),
    )
    assert "\nmf6\n" in text


def test_config_override_unknown():
    with pytest.raises(KeyError):
        load_config().updated(nonsense=1)


def test_config_section_override():
    config = load_config().updated(cluster__host="hal9.directory.intra")
    assert config.cluster["host"] == "hal9.directory.intra"


def test_unc_path_of_p_drive():
    mounts = load_config().paths["mounts"]
    unc = "\\\\storage005.directory.intra\\11200000-x\\run"
    assert to_remote(unc, mounts) == PurePosixPath("/p/11200000-x/run")
    # other projects are on other file servers, all /p on the cluster
    unc = "\\\\Storage012.directory.intra\\11200001-y\\run"
    assert to_remote(unc, mounts) == PurePosixPath("/p/11200001-y/run")
    assert to_remote("//storage012.other.intra/x", mounts) is None


def test_wildcard_mount():
    from imod_hpc.paths import mount_prefix
    from imod_hpc.pythonjob import _mount_root

    mounts = {"P:/": "/p/", "//storage*.directory.intra/": "/p/"}
    unc = "//storage012.directory.intra/11200001-y/run"
    assert mount_prefix(unc, mounts) == "//storage012.directory.intra/"
    assert _mount_root(Path(unc), mounts) == Path("//storage012.directory.intra/")
    assert mount_prefix("C:/data", mounts) is None
    # a cluster path, on the cluster itself
    assert _mount_root(Path("/p/11200001-y/run"), mounts) == Path("/p/")
    assert _mount_root(Path("/home/user/run"), mounts) is None
    # a star is one part of a path, not more
    assert to_remote("//storage1/x.directory.intra/y", mounts) is None
    # back to the drive letter, never to a pattern
    assert to_local("/p/11200001-y/run", mounts) == Path("P:/11200001-y/run")


def test_parse_sinfo():
    from imod_hpc.partitions import parse_sinfo
    from imod_hpc.tests.fakes import SINFO

    found = {p.name: p for p in parse_sinfo(SINFO)}
    assert found["1vcpu"].memory_gb == pytest.approx(7.9)
    assert found["44vcpu"].cores == 44
    assert found["44vcpu"].max_days == 24
    # created on demand: cores from the built-in table
    assert found["test"].cores == 4
    assert found["test"].max_days == pytest.approx(30 / 1440)
    assert found["gpu"].memory_gb == pytest.approx(380)


def test_parse_sinfo_heterogeneous_takes_smallest():
    from imod_hpc.partitions import parse_sinfo

    found = parse_sinfo("mixed|8|64000|1-00:00:00\nmixed|16|128000|1-00:00:00\n", [])
    assert (found[0].cores, found[0].memory_gb) == (8, 64)


def test_check_time():
    from imod_hpc.partitions import DELTARES, TEST, check_time

    check_time(Placement("44vcpu", 1, 4), "24-00:00:00", DELTARES)
    with pytest.raises(ValueError, match="exceeds the limit"):
        check_time(Placement("44vcpu", 1, 4), "25-00:00:00", DELTARES)
    with pytest.raises(ValueError, match="exceeds the limit"):
        check_time(Placement("test", 1, 1), "0-01:00:00", DELTARES + [TEST])


def test_place_unknown_partition():
    from imod_hpc.partitions import DELTARES

    with pytest.raises(ValueError, match="does not exist"):
        place(1, "4pcpu", partitions=DELTARES)


def test_module_lines():
    lines = jobscript.module_lines(["modflow/6.*", "gdal/3.8"])
    text = "\n".join(lines)
    assert "imodhpc_load() {" in text
    assert "imodhpc_load 'modflow/6.*'" in text
    assert "module load gdal/3.8 ||" in text
    assert "imodhpc_load()" not in "\n".join(jobscript.module_lines(["gdal/3.8"]))


def test_profiles(tmp_path, monkeypatch):
    from imod_hpc.config import list_profiles

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("IMOD_HPC_CONFIG", raising=False)
    monkeypatch.delenv("IMOD_HPC_PROFILE", raising=False)
    assert load_config().profile == "hal8"
    assert load_config(profile="hal9").cluster["host"] == "hal9.directory.intra"
    (tmp_path / "imod-hpc.toml").write_text(
        'profile = "azure-vm"\n'
        '[job]\ntime = "0-02:00:00"\n'
        '[profiles.azure-vm.cluster]\nhost = "10.1.2.3"\nuser = "azureuser"\n'
        "[profiles.azure-vm.job]\nmodules = []\n"
    )
    config = load_config()
    assert config.profile == "azure-vm"
    assert config.cluster["host"] == "10.1.2.3"
    assert config.user == "azureuser"
    assert config.job["modules"] == []
    assert config.job["time"] == "0-02:00:00"  # file settings kept
    assert load_config(profile="hal8").cluster["host"] == "hal8.directory.intra"
    monkeypatch.setenv("IMOD_HPC_PROFILE", "hal9")
    assert load_config().profile == "hal9"
    assert "azure-vm" in list_profiles()
    with pytest.raises(KeyError, match="Unknown profile"):
        load_config(profile="nope")
