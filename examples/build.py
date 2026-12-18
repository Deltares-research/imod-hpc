"""
Build an iMOD Python model: flow and chloride transport in a coastal box.

The input is a conductivity field on a fine grid (as from GeoTOP or REGIS), regridded
to the model grid. The regridding works on dask arrays, so it uses every core it
gets: on a laptop or on a cluster node.

Used in two ways (see the how-tos in the imod-hpc documentation):

* imported by ``local_build_hpc_run.py``, which builds on the laptop;
* run as a script on a cluster node by ``build_and_run_on_hpc.py``::

      python build.py <input.nc> <output folder> [--partitions N] [--dump]

The script uses no imod-hpc: the paths it gets as arguments are already the
cluster's paths.
"""

import argparse
import os
import time
from pathlib import Path

import imod
import numpy as np
import xarray as xr
import xugrid as xu

CELL = 100.0  # model cell size (m)


def open_input(path: str | Path) -> xr.DataArray:
    """Open the fine conductivity field lazily: one dask chunk per layer."""
    return xr.open_dataset(path, chunks={"layer": 1})["k"]


def model_grid(k: xr.DataArray, cell: float = CELL) -> xr.DataArray:
    """An empty grid with cells of ``cell`` m over the extent of ``k``."""
    xmin = float(k.x.min() - 0.5 * abs(k.dx))
    xmax = float(k.x.max() + 0.5 * abs(k.dx))
    ymin = float(k.y.min() - 0.5 * abs(k.dy))
    ymax = float(k.y.max() + 0.5 * abs(k.dy))
    return imod.util.empty_2d(cell, xmin, xmax, -cell, ymin, ymax)


def regrid_k(k: xr.DataArray, like: xr.DataArray) -> xr.DataArray:
    """Upscale horizontal conductivity with the geometric mean (xugrid)."""
    source = k.isel(layer=0, drop=True)
    regridder = xu.OverlapRegridder(source=source, target=like, method="geometric_mean")
    return regridder.regrid(k)


def build_simulation(
    k: xr.DataArray, name: str = "coast"
) -> imod.mf6.Modflow6Simulation:
    """
    Build the simulation from a conductivity field on the model grid.

    Sea water (18 g/l chloride) on the west side, fresh recharge on top, 10 yearly
    stress periods, layers of 10 m.
    """
    k = k.compute()  # the regridding happens here, on all cores
    layer = k["layer"]
    nlay = layer.size
    idomain = xr.ones_like(k, dtype=int)
    bottom = xr.DataArray(-10.0 * np.arange(1, nlay + 1), {"layer": layer}, ("layer",))

    head = xr.full_like(k, np.nan)
    head[:, :, 0] = 0.0
    conc = xr.full_like(k, np.nan)
    conc[:, :, 0] = 18.0
    rate = xr.full_like(k.isel(layer=[0]), 0.001)

    gwf = imod.mf6.GroundwaterFlowModel(save_flows=True)
    gwf["dis"] = imod.mf6.StructuredDiscretization(
        top=0.0, bottom=bottom, idomain=idomain
    )
    gwf["npf"] = imod.mf6.NodePropertyFlow(
        icelltype=0, k=k, k33=0.1 * k, save_flows=True
    )
    gwf["ic"] = imod.mf6.InitialConditions(start=0.0)
    gwf["sto"] = imod.mf6.SpecificStorage(
        specific_storage=1e-5, specific_yield=0.15, transient=False, convertible=0
    )
    gwf["chd"] = imod.mf6.ConstantHead(
        head,
        concentration=conc.expand_dims(species=["cl"]),
        concentration_boundary_type="aux",
    )
    gwf["rch"] = imod.mf6.Recharge(
        rate, concentration=xr.zeros_like(rate).expand_dims(species=["cl"])
    )
    gwf["oc"] = imod.mf6.OutputControl(save_head="all", save_budget="all")

    gwt = imod.mf6.GroundwaterTransportModel()
    gwt["dis"] = gwf["dis"]
    gwt["ic"] = imod.mf6.InitialConditions(start=0.0)
    gwt["adv"] = imod.mf6.AdvectionTVD()
    gwt["dsp"] = imod.mf6.Dispersion(
        diffusion_coefficient=1e-4,
        longitudinal_horizontal=1.0,
        transversal_horizontal1=0.1,
    )
    gwt["mst"] = imod.mf6.MobileStorageTransfer(porosity=0.3)
    gwt["ssm"] = imod.mf6.SourceSinkMixing.from_flow_model(gwf, species="cl")
    gwt["oc"] = imod.mf6.OutputControl(save_concentration="all")

    simulation = imod.mf6.Modflow6Simulation(name)
    simulation["flow"] = gwf
    simulation["flow_solver"] = imod.mf6.SolutionPresetComplex(modelnames=["flow"])
    simulation["t_cl"] = gwt
    simulation["s_cl"] = imod.mf6.SolutionPresetComplex(modelnames=["t_cl"])
    times = [
        np.datetime64("2000-01-01") + np.timedelta64(365 * i, "D") for i in range(11)
    ]
    simulation.create_time_discretization(additional_times=times)
    return simulation


def split(
    simulation: imod.mf6.Modflow6Simulation, n: int
) -> imod.mf6.Modflow6Simulation:
    """Split into ``n`` partitions of about equal numbers of active cells."""
    idomain = simulation["flow"]["dis"]["idomain"]
    labels = imod.prepare.create_partition_labels(idomain, n)
    return simulation.split(labels)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="NetCDF file with the fine conductivity field k")
    parser.add_argument("output", help="folder to write the simulation to")
    parser.add_argument("--partitions", type=int, default=1, help="split for MPI")
    parser.add_argument(
        "--dump",
        action="store_true",
        help="also dump the simulation, to open the results elsewhere",
    )
    args = parser.parse_args()
    start = time.perf_counter()
    print(f"cores: {os.environ.get('IMOD_HPC_CORES', os.cpu_count())}", flush=True)

    k = regrid_k(open_input(args.input), model_grid(open_input(args.input)))
    simulation = build_simulation(k)
    if args.partitions > 1:
        simulation = split(simulation, args.partitions)
    output = Path(args.output)
    simulation.write(output)
    if args.dump:
        simulation.dump(output / "dump")
    print(f"built {output} in {time.perf_counter() - start:.0f} s", flush=True)


if __name__ == "__main__":
    main()
