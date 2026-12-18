"""
Make an example input: a conductivity field on a fine grid, as a NetCDF file.

Stands in for real input such as GeoTOP or REGIS. Usage::

    python make_input.py P:/11200000-project/imod-hpc-example/input/k.nc [--cells 800]

``--cells`` is the number of 25 m cells along each side; the default (800 by 800,
4 layers) gives a model of 200 by 200 cells of 100 m.
"""

import argparse
from pathlib import Path

import numpy as np
import xarray as xr


def conductivity(cells: int, nlay: int = 4, cell: float = 25.0) -> xr.DataArray:
    rng = np.random.default_rng(42)
    x = np.arange(cells) * cell + 0.5 * cell
    y = np.arange(cells)[::-1] * cell + 0.5 * cell
    # log-normal conductivity, a sandier layer 2
    log_k = rng.normal(1.0, 0.5, (nlay, cells, cells))
    log_k[1] += 0.5
    return xr.DataArray(
        10.0**log_k,
        coords={
            "layer": np.arange(1, nlay + 1),
            "y": y,
            "x": x,
            "dx": cell,
            "dy": -cell,
        },
        dims=("layer", "y", "x"),
        name="k",
        attrs={"units": "m/d"},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", help="NetCDF file to write")
    parser.add_argument("--cells", type=int, default=800)
    args = parser.parse_args()
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    conductivity(args.cells).to_netcdf(path)
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
