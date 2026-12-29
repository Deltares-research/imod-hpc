"""
Check a Python script before running it on the cluster (:func:`submit_python`).

The check reads the script; it does not run it. It reports what would probably
fail on a Linux compute node, and whether the script would gain from the cluster
at all: a script that works on one core gains nothing from a node with 44, and
waits in the queue first.
"""

import ast
import glob
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from imod_hpc.config import load_config
from imod_hpc.paths import _mounted, cluster_prefix

FAIL, WARN, INFO = "FAIL", "WARN", "INFO"

DATA_SUFFIXES = {
    ".nc",
    ".idf",
    ".ipf",
    ".tif",
    ".tiff",
    ".asc",
    ".shp",
    ".gpkg",
    ".csv",
    ".txt",
    ".zarr",
    ".prj",
    ".nam",
    ".toml",
    ".yaml",
    ".yml",
    ".json",
    ".xlsx",
    ".parquet",
    ".feather",
    ".pkl",
    ".npy",
    ".gen",
    ".isg",
}

# Modules that only exist on Windows.
WINDOWS_MODULES = {
    "winreg",
    "_winreg",
    "msvcrt",
    "winsound",
    "_winapi",
    "win32api",
    "win32con",
    "win32com",
    "win32file",
    "win32process",
    "pythoncom",
    "pywintypes",
    "wmi",
}

# Libraries whose work runs on many cores (through dask or threads).
PARALLEL_MODULES = {"dask", "distributed", "xarray", "imod", "xugrid", "rioxarray"}
# Calls that make or compute dask arrays, or do heavy grid work in iMOD Python.
HEAVY_CALLS = {
    "open_mfdataset": "opens many files as one dask dataset",
    "open_dataset": "opens a NetCDF file (lazily with chunks)",
    "open_zarr": "opens a zarr store as dask arrays",
    "chunk": "chunks arrays for dask",
    "compute": "computes dask arrays",
    "persist": "computes dask arrays",
    "regrid_like": "regrids (iMOD Python)",
    "regrid": "regrids",
    "Regridder": "regrids",
    "OverlapRegridder": "regrids (xugrid)",
    "BarycentricInterpolator": "regrids (xugrid)",
    "RegridderWeightsCache": "regrids (iMOD Python)",
    "from_imod5_data": "converts an iMOD5 model (iMOD Python)",
    "open_projectfile_data": "reads an iMOD5 project file (iMOD Python)",
    "split": "splits a simulation into partitions",
    "write": "writes model input",
    "to_netcdf": "writes NetCDF",
    "to_zarr": "writes zarr",
}
# Of these, the calls that mostly read or write: not heavy by themselves.
LIGHT_CALLS = {"open_dataset", "write", "to_netcdf", "to_zarr"}
PROCESS_CALLS = {
    "Client": "a dask.distributed Client",
    "LocalCluster": "a dask.distributed LocalCluster",
    "Pool": "a multiprocessing Pool",
    "ProcessPoolExecutor": "a ProcessPoolExecutor",
    "Parallel": "joblib Parallel",
}


@dataclass
class Finding:
    """One finding of :func:`check_script`: level FAIL, WARN or INFO."""

    level: str
    line: int
    message: str

    def __str__(self) -> str:
        where = f"line {self.line}: " if self.line else ""
        return f"[{self.level}] {where}{self.message}"


@dataclass
class ScriptCheck:
    """
    Result of :func:`check_script`.

    Parameters
    ----------
    script : Path
    findings : list of Finding
        What may fail on the cluster, worst first.
    benefit : str
        "likely", "possible" or "unlikely": whether the script gains from the
        many cores and the memory of a node.
    reasons : list of str
        Why.
    input_gb : float
        Size of the existing input files and folders the script names.
    """

    script: Path
    findings: list[Finding] = field(default_factory=list)
    benefit: str = "unlikely"
    reasons: list[str] = field(default_factory=list)
    input_gb: float = 0.0

    @property
    def ok(self) -> bool:
        """Whether nothing is expected to fail (no FAIL findings)."""
        return not any(f.level == FAIL for f in self.findings)

    def __str__(self) -> str:
        lines = [f"Script check: {self.script}"]
        if self.findings:
            lines += [str(f) for f in self.findings]
        else:
            lines.append("No problems found.")
        lines.append(f"Benefit of the cluster: {self.benefit}")
        lines += [f"  - {reason}" for reason in self.reasons]
        return "\n".join(lines)


def _heavy(node: ast.Call, name: str) -> bool:
    """Whether a call with a common name (split, write) is model work."""
    if name not in ("split", "write"):
        return True
    owner = node.func.value if isinstance(node.func, ast.Attribute) else None
    if isinstance(owner, ast.Constant):
        return False  # "a,b".split(",")
    if node.args and isinstance(node.args[0], ast.Constant):
        # text.split(","), file.write("text"); simulation.write("P:/run") is a path
        value = node.args[0].value
        return (
            name == "write"
            and isinstance(value, str)
            and ("/" in value or "\\" in value)
        )
    return name == "split" or bool(node.args)


def _call_name(node: ast.Call) -> str:
    func = node.func
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return ""


def _dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Attribute):
        return f"{_dotted(node.value)}.{node.attr}"
    if isinstance(node, ast.Name):
        return node.id
    return ""


def _is_main_guard(node: ast.AST) -> bool:
    if not isinstance(node, ast.If) or not isinstance(node.test, ast.Compare):
        return False
    parts = [node.test.left, *node.test.comparators]
    names = {p.id for p in parts if isinstance(p, ast.Name)}
    values = {p.value for p in parts if isinstance(p, ast.Constant)}
    return "__name__" in names and "__main__" in values


def _parents(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    parents = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    return parents


def _inside(
    node: ast.AST, parents: dict[ast.AST, ast.AST], kinds: tuple[type, ...]
) -> bool:
    while node in parents:
        node = parents[node]
        if isinstance(node, kinds):
            return True
    return False


def _guarded(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    while node in parents:
        node = parents[node]
        if _is_main_guard(node):
            return True
    return False


def _wrapped_in_path(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    """Whether a string is (part of) the argument of imod_hpc.path(...)."""
    while node in parents:
        node = parents[node]
        if isinstance(node, ast.Call):
            name = _dotted(node.func)
            return name in ("path", "imod_hpc.path", "paths.path")
        if not isinstance(node, (ast.JoinedStr, ast.FormattedValue, ast.BinOp)):
            return False
    return False


def _strings(tree: ast.AST) -> list[tuple[ast.AST, str, int]]:
    """String literals, and the leading text of f-strings."""
    found: list[tuple[ast.AST, str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            found.append((node, node.value, node.lineno))
        elif isinstance(node, ast.JoinedStr) and node.values:
            first = node.values[0]
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                found.append((node, first.value, node.lineno))
    # f-string parts also appear as constants; keep the f-string only
    parts = {
        id(v)
        for node in ast.walk(tree)
        if isinstance(node, ast.JoinedStr)
        for v in node.values
    }
    return [item for item in found if id(item[0]) not in parts]


_DRIVE = re.compile(r"^[A-Za-z]:[\\/]")
_UNC = re.compile(r"^(\\\\|//)[^\\/\s]+[\\/]")
_GLOB = re.compile(r"[*?\[{]")


def _looks_like_relative_path(text: str) -> bool:
    if not text or len(text) > 260 or "\n" in text or "://" in text:
        return False
    if text.startswith(("-", "%", "<", "{")) or " " in text.strip("/\\"):
        return False
    suffix = Path(text.replace("\\", "/")).suffix.lower()
    return suffix in DATA_SUFFIXES or ("/" in text or "\\" in text) and "." in text


def _true_case(path: Path) -> Path | None:
    """
    The path with the case of the names on disk; None if a part does not exist
    or has a pattern.
    """
    parts = path.parts
    current = Path(parts[0])
    for part in parts[1:]:
        if _GLOB.search(part):
            return None
        try:
            names = os.listdir(current)
        except OSError:
            return None
        if part in names:
            current = current / part
            continue
        matches = [name for name in names if name.lower() == part.lower()]
        if not matches:
            return None
        current = current / matches[0]
    return current


def _size_gb(path: Path) -> float:
    """Size of a file, a folder (recursive) or a glob pattern, in GB."""
    text = str(path)
    paths = (
        [Path(p) for p in glob.glob(text, recursive=True)]
        if _GLOB.search(text)
        else [path]
    )
    total = 0
    for item in paths[:10000]:
        if item.is_file():
            total += item.stat().st_size
        elif item.is_dir():
            for root, _, files in os.walk(item):
                for name in files:
                    try:
                        total += os.stat(os.path.join(root, name)).st_size
                    except OSError:
                        pass
    return total / 1e9


def _check_case(text: str, local: Path, line: int, result: ScriptCheck) -> None:
    """Compare the case of the names written in the script with those on disk."""
    true = _true_case(Path(local.as_posix()))
    if true is None:
        return
    # only the names written in the script, not the folder it is relative to
    n = len(Path(text.replace("\\", "/")).parts) - (1 if _DRIVE.match(text) else 0)
    written = Path(local.as_posix()).parts[-n:] if n > 0 else ()
    on_disk = true.parts[-n:] if n > 0 else ()
    if written != on_disk:
        result.findings.append(
            Finding(
                FAIL,
                line,
                f"'{text}': the names on disk have other upper/lower case "
                f"(on disk: {true.as_posix()}). Windows does not mind, Linux does.",
            )
        )


def _check_paths(
    tree: ast.AST,
    parents: dict[ast.AST, ast.AST],
    workdir: Path,
    mounts: dict[str, str],
    result: ScriptCheck,
    max_paths: int = 100,
) -> None:
    seen: set[str] = set()
    for node, text, line in _strings(tree):
        if len(seen) >= max_paths:
            break
        absolute = bool(_DRIVE.match(text) or _UNC.match(text))
        if absolute:
            seen.add(text)
            if _mounted(text, mounts) is None:
                result.findings.append(
                    Finding(
                        FAIL,
                        line,
                        f"'{text}' is not on a drive the cluster can see "
                        f"({', '.join(mounts)}): move the data to the shared drive.",
                    )
                )
                continue
            if not _wrapped_in_path(node, parents):
                result.findings.append(
                    Finding(
                        FAIL,
                        line,
                        f"'{text}' is a Windows path: on the cluster it is "
                        f"'{_mounted(text, mounts)}'. Wrap it in imod_hpc.path(...) "
                        "or pass it as an argument of the script.",
                    )
                )
            local = Path(text)
        elif _looks_like_relative_path(text):
            local = workdir / text.replace("\\", "/")
            exists = local.exists() or bool(_GLOB.search(text))
            if not exists:
                continue
            seen.add(text)
            if "\\" in text:
                result.findings.append(
                    Finding(
                        FAIL,
                        line,
                        f"'{text}' has backslashes, which Linux does not read as "
                        "folder separators: use '/'.",
                    )
                )
        else:
            continue
        if isinstance(node, ast.Constant):  # f-string: only the start is known
            _check_case(text, local, line, result)
        if local.exists() or _GLOB.search(str(local)):
            result.input_gb += _size_gb(local)


def _check_calls(
    tree: ast.Module, parents: dict[ast.AST, ast.AST], result: ScriptCheck
) -> tuple[set[str], set[str]]:
    """Check calls and imports; return the imported modules and heavy work."""
    modules: set[str] = set()
    heavy: set[str] = set()
    has_guard = any(_is_main_guard(node) for node in tree.body)
    processes = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            modules.add(node.module.split(".")[0])
            if node.module.startswith(("dask.distributed", "distributed")):
                modules.add("distributed")
        if not isinstance(node, ast.Call):
            continue
        name = _call_name(node)
        dotted = _dotted(node.func)
        if name in HEAVY_CALLS and _heavy(node, name):
            heavy.add(f"{name}: {HEAVY_CALLS[name]}")
        if name in PROCESS_CALLS:
            processes.append((node, name))
        if name == "LocalCluster":
            for keyword in node.keywords:
                if keyword.arg == "n_workers" and isinstance(
                    keyword.value, ast.Constant
                ):
                    result.findings.append(
                        Finding(
                            WARN,
                            node.lineno,
                            f"LocalCluster(n_workers={keyword.value.value!r}) uses that "
                            "many workers on any node: use "
                            "int(os.environ.get('IMOD_HPC_CORES', ...)).",
                        )
                    )
        if name == "run" and isinstance(node.func, ast.Attribute):
            owner = _dotted(node.func.value)
            if owner == "subprocess":
                text = ast.unparse(node)
                if "mf6" in text.lower():
                    result.findings.append(
                        Finding(
                            WARN,
                            node.lineno,
                            "runs mf6: MODFLOW is not loaded in a Python job. Leave "
                            "the run out and chain it: imod_hpc.submit(folder, "
                            "after=build_job), or set python__modules=['modflow/6.*'].",
                        )
                    )
            elif owner not in ("asyncio", "pytest"):
                result.findings.append(
                    Finding(
                        WARN,
                        node.lineno,
                        f"{owner or '...'}.run(): if this runs MODFLOW, it fails in a "
                        "Python job (no MODFLOW loaded). Leave the run out and chain "
                        "it with imod_hpc.submit(folder, after=build_job).",
                    )
                )
        if dotted == "input":
            result.findings.append(
                Finding(FAIL, node.lineno, "input(): a job cannot answer questions.")
            )
        if dotted in ("plt.show", "matplotlib.pyplot.show"):
            result.findings.append(
                Finding(
                    INFO,
                    node.lineno,
                    "plt.show() shows nothing on a node: save figures to files.",
                )
            )
        if dotted in ("Path.home", "os.path.expanduser", "pathlib.Path.home"):
            result.findings.append(
                Finding(
                    WARN,
                    node.lineno,
                    f"{dotted}(): the home folder on the cluster is not your home "
                    "folder on Windows.",
                )
            )
        if dotted == "os.startfile":
            result.findings.append(
                Finding(FAIL, node.lineno, "os.startfile exists only on Windows.")
            )
    for node in ast.walk(tree):
        if isinstance(node, ast.Subscript) and _dotted(node.value) == "os.environ":
            key = node.slice
            if isinstance(key, ast.Constant) and key.value in (
                "USERPROFILE",
                "APPDATA",
                "LOCALAPPDATA",
                "USERNAME",
                "COMPUTERNAME",
            ):
                result.findings.append(
                    Finding(
                        FAIL,
                        node.lineno,
                        f"os.environ['{key.value}'] does not exist on Linux.",
                    )
                )
    for module in sorted(modules & WINDOWS_MODULES):
        result.findings.append(
            Finding(FAIL, 0, f"imports {module}, which exists only on Windows.")
        )
    needs = {
        "Client": {"distributed", "dask"},
        "LocalCluster": {"distributed", "dask"},
        "Pool": {"multiprocessing"},
        "Parallel": {"joblib"},
        "ProcessPoolExecutor": {"concurrent"},
    }
    processes = [(n, name) for n, name in processes if needs[name] & modules]
    heavy = {h for h in heavy if not h.startswith("split") or "imod" in modules}
    for node, name in processes:
        in_function = _inside(node, parents, (ast.FunctionDef, ast.AsyncFunctionDef))
        if not _guarded(node, parents) and not (in_function and has_guard):
            result.findings.append(
                Finding(
                    FAIL,
                    node.lineno,
                    f"{PROCESS_CALLS.get(name, name)} starts worker processes, but "
                    "not under 'if __name__ == \"__main__\":'. The workers would run "
                    "the whole script again. Put the script's work under that clause.",
                )
            )
    return modules, heavy


def _benefit(modules: set[str], heavy: set[str], result: ScriptCheck) -> None:
    parallel = sorted(modules & PARALLEL_MODULES)
    reasons = []
    if parallel:
        reasons.append(
            f"uses {', '.join(parallel)}: work that dask can spread over cores"
        )
    else:
        reasons.append(
            "imports no dask, xarray, imod or xugrid: the work probably runs on one "
            "core, which a node does not make faster"
        )
    reasons += sorted(heavy)
    if result.input_gb >= 0.01:
        reasons.append(f"reads or writes about {result.input_gb:.2f} GB of named files")
    else:
        reasons.append(
            "data size unknown: the script names no large files (paths from arguments "
            "or settings files are not seen)"
        )
    big = result.input_gb >= 2.0
    heavy_work = any(h.split(":")[0] not in LIGHT_CALLS for h in heavy) or bool(
        modules & {"distributed"}
    )
    if parallel and (heavy_work or big):
        result.benefit = "likely"
        if big:
            reasons.append(
                "large input: a node has much more memory than a laptop (16vcpu "
                "128 GB, 44vcpu 354 GB)"
            )
    elif parallel:
        result.benefit = "possible"
        reasons.append(
            "no heavy dask work or large input found: time a run on your laptop; "
            "below a few minutes, the queue and the first environment install cost "
            "more than they save"
        )
    else:
        result.benefit = "unlikely"
        reasons.append(
            "a single-core script only gains from a node if it needs more memory "
            "than your laptop has"
        )
    result.reasons = reasons


_ORDER = {FAIL: 0, WARN: 1, INFO: 2}


def check_script(
    script: str | Path,
    project: str | Path | None = None,
    folder: str | Path | None = None,
    mounts: dict[str, str] | None = None,
) -> ScriptCheck:
    """
    Check whether a Python script will probably work on the cluster, and whether it
    would gain from it.

    The script is read, not run. Checks:

    * the pixi project: found, on the shared drive, with the Linux platform;
    * paths in the script: drives the cluster cannot see, Windows paths not
      wrapped in :func:`imod_hpc.path`, upper/lower case that differs from the
      files on disk, backslashes in relative paths;
    * worker processes (dask ``Client``/``LocalCluster``, ``multiprocessing``)
      started outside ``if __name__ == "__main__":``, and fixed worker counts;
    * calls that fail or behave differently in a job: running MODFLOW,
      ``input()``, ``plt.show()``, the home folder, Windows-only modules.

    The benefit is "likely" when the script uses dask-based libraries (dask,
    xarray, iMOD Python, xugrid) for heavy work (regridding, many files, iMOD5
    conversion, splitting) or names more than 2 GB of input; "possible" when it
    uses them without such signs; "unlikely" for a script without them.

    Parameters
    ----------
    script : str or Path
    project : str or Path, optional
        The pixi project; defaults to the script's.
    folder : str or Path, optional
        The folder the script will run in, for relative paths; defaults to the
        project folder.
    mounts : dict, optional
        Defaults to ``[paths] mounts`` of the settings.

    Returns
    -------
    ScriptCheck
        Print it for a report; ``.ok`` is False if something will probably fail.
    """
    from imod_hpc.pythonjob import _mount_root, check_project, find_manifest

    script = Path(script).absolute()
    mounts = mounts if mounts is not None else load_config().paths["mounts"]
    result = ScriptCheck(script)
    if not script.is_file():
        result.findings.append(Finding(FAIL, 0, f"Script not found: {script}"))
        return result
    manifest = None
    try:
        if project is None:
            manifest = find_manifest(script, _mount_root(script, mounts))
        else:
            project = Path(project).absolute()
            manifest = project if project.is_file() else find_manifest(project)
        check_project(manifest)
    except (FileNotFoundError, ValueError) as error:
        result.findings.append(Finding(FAIL, 0, str(error)))
    for what, path in (("script", script), ("project", manifest)):
        if path is None:
            continue
        # on the cluster itself the script has a cluster path (/p/...)
        text = path.as_posix()
        if _mounted(text, mounts) is None and cluster_prefix(text, mounts) is None:
            result.findings.append(
                Finding(
                    FAIL,
                    0,
                    f"The {what} ({path}) is not on a drive the cluster can see "
                    f"({', '.join(mounts)}).",
                )
            )
    workdir = (
        Path(folder).absolute()
        if folder is not None
        else (manifest.parent if manifest is not None else script.parent)
    )
    source = script.read_text(encoding="utf-8-sig")
    try:
        tree = ast.parse(source, filename=str(script))
    except SyntaxError as error:
        result.findings.append(
            Finding(FAIL, error.lineno or 0, f"syntax error: {error.msg}")
        )
        return result
    parents = _parents(tree)
    _check_paths(tree, parents, workdir, mounts, result)
    modules, heavy = _check_calls(tree, parents, result)
    _benefit(modules, heavy, result)
    result.findings.sort(key=lambda f: (_ORDER[f.level], f.line))
    return result
