"""
A small test simulation, for the health check and the tests. Needs iMOD Python.
"""

from typing import Any

import numpy as np
import xarray as xr


def box(
    name: str = "box",
    nlay: int = 4,
    nrow: int = 30,
    ncol: int = 40,
    nper: int = 10,
) -> Any:
    """
    Return a MODFLOW 6 simulation of flow and chloride transport in a box.

    Cells of 100 m by 100 m by 10 m: sea water enters from the west, fresh recharge
    infiltrates on top, yearly stress periods. The default (4 x 30 x 40 cells, 10
    periods) runs in about a second.

    Parameters
    ----------
    name : str, optional
    nlay, nrow, ncol : int, optional
        Number of layers, rows and columns.
    nper : int, optional
        Number of yearly stress periods.

    Returns
    -------
    imod.mf6.Modflow6Simulation
    """
    import imod

    cell = 100.0
    layer = np.arange(1, nlay + 1)
    y = np.arange(nrow * cell, 0.0, -cell) - 0.5 * cell
    x = np.arange(0.0, ncol * cell, cell) + 0.5 * cell
    coords = {"layer": layer, "y": y, "x": x, "dx": cell, "dy": -cell}
    dims = ("layer", "y", "x")

    def grid(value: float) -> xr.DataArray:
        return xr.DataArray(
            np.full((nlay, nrow, ncol), value), coords=coords, dims=dims
        )

    idomain = grid(1).astype(int)
    bottom = xr.DataArray(-10.0 * layer, {"layer": layer}, ("layer",))
    head = grid(np.nan)
    head[:, :, 0] = 0.0
    conc = grid(np.nan)
    conc[:, :, 0] = 18.0

    gwf = imod.mf6.GroundwaterFlowModel(save_flows=True)
    gwf["dis"] = imod.mf6.StructuredDiscretization(
        top=0.0, bottom=bottom, idomain=idomain
    )
    gwf["npf"] = imod.mf6.NodePropertyFlow(
        icelltype=0, k=grid(10.0), k33=grid(1.0), save_flows=True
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
    rate = grid(0.001).isel(layer=[0])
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
    simulation["flow_solver"] = imod.mf6.SolutionPresetModerate(modelnames=["flow"])
    simulation["t_cl"] = gwt
    simulation["s_cl"] = imod.mf6.SolutionPresetModerate(modelnames=["t_cl"])
    times = [
        np.datetime64("2000-01-01") + np.timedelta64(365 * i, "D")
        for i in range(nper + 1)
    ]
    simulation.create_time_discretization(additional_times=times)
    return simulation


def split(simulation: Any, n: int) -> Any:
    """
    Split a simulation in ``n`` strips along x, for a parallel run.

    Returns
    -------
    imod.mf6.Modflow6Simulation
    """
    idomain = simulation["flow"]["dis"]["idomain"].isel(layer=0, drop=True)
    labels = xr.zeros_like(idomain)
    labels[:] = np.minimum(
        (np.arange(idomain.sizes["x"]) * n) // idomain.sizes["x"], n - 1
    )
    return simulation.split(labels)
