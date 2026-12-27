"""
How the files of a job get to the cluster and back.

Two ways, chosen per profile with ``[paths] exchange``:

* ``"shared"``: the cluster sees the folder through a shared drive (P: is /p on
  HAL8), directly or after a copy to the staging folder (see
  :func:`imod_hpc.jobs.prepare_folder`). Logs and results can be read while the job
  runs.
* ``"ssh"``: the folder is sent over the ssh connection as one compressed tar
  stream, to ``[paths] remote_work``/<project>/<folder in the project>, and the
  files the job wrote are fetched when it is over. Logs and progress are read over
  ssh meanwhile. For a cluster without the shared drive: Snellius, a VM in Azure.

The project of a folder is the nearest folder above it (or itself) with
``imod-hpc.toml``, ``pixi.toml`` or ``.git``. Folders next to each other in the
project are next to each other on the cluster.
"""

import os
import shlex
import subprocess
import tarfile
from pathlib import Path, PurePosixPath
from typing import IO

from imod_hpc import runtime
from imod_hpc.cluster import Cluster, SlurmError

JOB_DIRECTORY = ".imod-hpc"  # job scripts and records, inside the run folder
SENT = f"{JOB_DIRECTORY}/sent"  # on the cluster: when the folder was sent
PROJECT_MARKERS = ("imod-hpc.toml", "pixi.toml", ".git")
# Not sent: imod-hpc's own files (top level), environments and repositories.
SKIPPED = {".pixi", ".git", "__pycache__", ".ipynb_checkpoints"}

_TAIL_BYTES = 1 << 20
_GONE = 3  # exit code of a command whose folder on the cluster is gone
_MISSING = 4  # exit code of a command whose file does not exist (yet)
_MARK = b"\n==imod-hpc== "


def kind(cluster: Cluster) -> str:
    """
    Return the exchange a cluster uses: "shared" or "ssh".

    On the cluster itself (executor "local") folders are local: "shared".
    """
    found = cluster.config.paths.get("exchange", "shared")
    if found not in ("shared", "ssh"):
        raise ValueError(f'[paths] exchange must be "shared" or "ssh", not {found!r}')
    return "shared" if cluster.executor == "local" else found


def project_root(folder: str | Path) -> Path:
    """
    Return the project a folder belongs to: the nearest folder above it, or
    itself, with ``imod-hpc.toml``, ``pixi.toml`` or ``.git``; else its parent.

    The home folder and the folders above it do not count.
    """
    folder = Path(folder).absolute()
    home = Path.home().absolute()
    for parent in [folder, *folder.parents]:
        if parent == home or parent in home.parents:
            break
        if any((parent / marker).exists() for marker in PROJECT_MARKERS):
            return parent
    return folder.parent if folder.parent != folder else folder


def remote_relative(folder: str | Path) -> PurePosixPath:
    """
    Return where a folder goes in ``[paths] remote_work``: <project>/<folder in
    the project>.
    """
    folder = Path(folder).absolute()
    root = project_root(folder)
    name = root.name or root.drive.rstrip(":").lower() or "root"
    return PurePosixPath(name, *folder.relative_to(root).parts)


def _members(folder: Path) -> list[tuple[Path, str]]:
    """Files and folders to send: (path, name in the archive)."""
    found = []
    for directory, folders, files in os.walk(folder):
        here = Path(directory)
        top = here == folder
        folders[:] = sorted(
            name
            for name in folders
            if name not in SKIPPED and not (top and name == JOB_DIRECTORY)
        )
        for name in [*folders, *sorted(files)]:
            path = here / name
            found.append((path, path.relative_to(folder).as_posix()))
    return found


def pack(folder: str | Path, stream: IO[bytes]) -> int:
    """
    Write a folder as a gzipped tar stream; return the bytes of its files.

    Leaves out the ``.imod-hpc`` folder at the top, and ``.pixi``, ``.git`` and
    ``__pycache__`` anywhere.
    """
    total = 0
    with tarfile.open(fileobj=stream, mode="w|gz") as tar:
        for path, name in _members(Path(folder)):
            if path.is_file():
                total += path.stat().st_size
            tar.add(path, arcname=name, recursive=False)
    return total


def _size(n: float) -> str:
    for unit in ("bytes", "kB", "MB", "GB"):
        if n < 1000 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "bytes" else f"{n:.1f} {unit}"
        n /= 1000
    return ""


def _host(cluster: Cluster) -> str:
    return str(cluster.config.cluster["host"])


def send(folder: str | Path, cluster: Cluster, verbose: bool = True) -> PurePosixPath:
    """
    Send a folder to the cluster, to ``[paths] remote_work``/<project>/<folder in
    the project>, and return the folder on the cluster.

    Files of an earlier send to the same folder are overwritten; others stay.
    """
    folder = Path(folder).absolute()
    work = str(cluster.config.paths.get("remote_work") or "").rstrip("/")
    if not work or any(c.isspace() for c in work):
        raise ValueError(
            "[paths] remote_work must be a folder on the cluster, without spaces, "
            f"for exchange over ssh, not {work!r}"
        )
    relative = remote_relative(folder)
    # remote_work unquoted: $HOME and $USER are those of the cluster.
    command = (
        f'd={work}/{shlex.quote(str(relative))} && mkdir -p "$d" && cd "$d" && '
        f"tar xzf - && mkdir -p {JOB_DIRECTORY} && touch {SENT} && pwd -P"
    )
    process = cluster.process(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    assert process.stdin is not None
    total = 0
    try:
        total = pack(folder, process.stdin)
        process.stdin.close()
    except (BrokenPipeError, OSError):  # the connection failed: see its message
        pass
    out, err = process.communicate()
    lines = out.decode(errors="replace").strip().splitlines()
    if process.returncode != 0 or not lines:
        message = err.decode(errors="replace").strip()
        raise SlurmError(
            f"Could not send {folder} to {_host(cluster)} ({process.returncode}):\n"
            f"{message}"
        )
    remote = PurePosixPath(lines[-1].strip())
    if verbose:
        print(
            f"imod-hpc: sent {folder.name} ({_size(total)}) to {_host(cluster)}:{remote}",
            flush=True,
        )
    return remote


def upload(cluster: Cluster, remote: PurePosixPath, relative: str, text: str) -> None:
    """Write a text file in a folder on the cluster."""
    path = shlex.quote(f"{remote}/{relative}")
    process = cluster.process(
        f'mkdir -p "$(dirname {path})" && cat > {path}',
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    _, err = process.communicate(text.encode())
    if process.returncode != 0:
        raise SlurmError(
            f"Could not write {remote}/{relative} on {_host(cluster)}:\n"
            f"{err.decode(errors='replace').strip()}"
        )


def _extract(tar: tarfile.TarFile, member: tarfile.TarInfo, folder: Path) -> None:
    if hasattr(tarfile, "data_filter"):
        tar.extract(member, folder, filter="data")
    else:  # Python before 3.11.4
        if member.name.startswith(("/", "..")) or "/../" in member.name:
            raise tarfile.TarError(f"Unsafe file name in the results: {member.name}")
        tar.extract(member, folder)


def fetch(
    cluster: Cluster, remote: PurePosixPath, local: Path, verbose: bool = True
) -> int:
    """
    Fetch the files written in a folder on the cluster since it was sent; return
    their number.
    """
    command = (
        f"cd {shlex.quote(str(remote))} && find . -type f -newer {SENT} "
        f"! -path ./{SENT} -print0 | tar czf - --null -T -"
    )
    process = cluster.process(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert process.stdout is not None and process.stderr is not None
    n = total = 0
    try:
        with tarfile.open(fileobj=process.stdout, mode="r|gz") as tar:
            for member in tar:
                _extract(tar, member, local)
                if member.isfile():
                    n += 1
                    total += member.size
    except tarfile.TarError as error:
        process.kill()
        process.wait()
        message = process.stderr.read().decode(errors="replace").strip()
        raise SlurmError(
            f"Could not fetch the results from {_host(cluster)}:{remote}:\n"
            f"{message or error}"
        ) from error
    process.stdout.read()
    process.wait()
    process.stderr.close()
    if verbose:
        print(
            f"imod-hpc: fetched {n} files ({_size(total)}) from "
            f"{_host(cluster)}:{remote} to {local}",
            flush=True,
        )
    return n


def remove(cluster: Cluster, remote: PurePosixPath) -> None:
    """Remove a folder that was sent to the cluster."""
    if len(remote.parts) < 4:  # "/", and at least three folders deep
        raise ValueError(f"Refusing to remove {remote} on the cluster")
    cluster.run(f"rm -rf -- {shlex.quote(str(remote))}", check=False)


def _tail_text(path: Path) -> str:
    """The end of a log or listing; all of it if the end has no time step."""
    size = path.stat().st_size
    with open(path, "rb") as f:
        f.seek(max(0, size - _TAIL_BYTES))
        text = f.read().decode(errors="replace")
    if size > _TAIL_BYTES and not runtime.SOLVING.search(text):
        text = path.read_text(errors="replace")
    return text


class SharedFiles:
    """
    The files of a job's folder, read on this machine: through the shared drive,
    or after they were fetched.
    """

    tail_seconds = 2.0  # how often to read a growing log

    def __init__(self, local: Path) -> None:
        self.local = local

    def read(self, relative: str, start: int = 0) -> tuple[int, bytes] | None:
        """Return the size of a file and its bytes from ``start``; None if missing."""
        path = self.local / relative
        if not path.is_file():
            return None
        size = path.stat().st_size
        if start >= size:
            return size, b""
        with open(path, "rb") as f:
            f.seek(start)
            return size, f.read(size - start)

    def find(self, patterns: list[str]) -> list[str]:
        """Return the files matching glob patterns, relative to the folder."""
        found = []
        for pattern in patterns:
            found += sorted(
                p.relative_to(self.local).as_posix() for p in self.local.glob(pattern)
            )
        return found

    def tails(
        self, names: list[str], pattern: str, newer_than: str | None
    ) -> list[str]:
        """
        Return the ends of files: ``names``, and those matching ``pattern`` that
        are not older than the file ``newer_than``.
        """
        since = 0.0
        if newer_than and (self.local / newer_than).is_file():
            since = (self.local / newer_than).stat().st_mtime
        paths = [self.local / name for name in names] + [
            path for path in self.local.glob(pattern) if path.stat().st_mtime >= since
        ]
        return [_tail_text(path) for path in paths if path.is_file()]


class SshFiles:
    """
    The files of a job's folder on the cluster, read over ssh; those on this
    machine once the folder on the cluster is gone.
    """

    tail_seconds = 15.0  # one ssh call each time

    def __init__(self, cluster: Cluster, local: Path, remote: PurePosixPath) -> None:
        self.cluster = cluster
        self.local = local
        self.remote = remote

    def _run(self, command: str) -> tuple[int, bytes]:
        try:
            code, out, _ = self.cluster.run_bytes(
                f"cd {shlex.quote(str(self.remote))} 2>/dev/null || exit {_GONE}; "
                + command
            )
        except (OSError, subprocess.TimeoutExpired):
            return -1, b""
        return code, out

    def read(self, relative: str, start: int = 0) -> tuple[int, bytes] | None:
        """As :meth:`SharedFiles.read`; None also if the cluster cannot be reached."""
        name = shlex.quote(relative)
        code, out = self._run(
            f"test -f {name} || exit {_MISSING}; stat -c %s {name}; tail -c +{start + 1} {name}"
        )
        if code == _GONE:
            return SharedFiles(self.local).read(relative, start)
        if code != 0:
            return None
        first, _, data = out.partition(b"\n")
        try:
            return int(first), data
        except ValueError:
            return None

    def find(self, patterns: list[str]) -> list[str]:
        """As :meth:`SharedFiles.find`."""
        # Patterns unquoted, for the shell to expand; they come from imod-hpc.
        code, out = self._run(
            f'for f in {" ".join(patterns)}; do test -f "$f" && echo "$f"; done; true'
        )
        if code == _GONE:
            return SharedFiles(self.local).find(patterns)
        return out.decode(errors="replace").split() if code == 0 else []

    def tails(
        self, names: list[str], pattern: str, newer_than: str | None
    ) -> list[str]:
        """As :meth:`SharedFiles.tails`, in one ssh call."""
        newer = f"-newer {shlex.quote(newer_than)}" if newer_than else ""
        listed = " ".join(shlex.quote(name) for name in names)
        code, out = self._run(
            f"for f in {listed} $(find . -maxdepth 1 -name {shlex.quote(pattern)} "
            f'{newer} 2>/dev/null); do test -f "$f" || continue; '
            "printf '\\n==imod-hpc== %s\\n' \"$f\"; "
            f'tail -c {_TAIL_BYTES} "$f"; done; true'
        )
        if code == _GONE:
            return SharedFiles(self.local).tails(names, pattern, newer_than)
        if code != 0:
            return []
        parts = out.split(_MARK)[1:]
        return [part.partition(b"\n")[2].decode(errors="replace") for part in parts]


def files(
    exchange: str, cluster: Cluster, local: Path, remote: PurePosixPath
) -> SharedFiles | SshFiles:
    """Return the files of a job's folder: :class:`SharedFiles` or :class:`SshFiles`."""
    if exchange == "ssh":
        return SshFiles(cluster, local, remote)
    return SharedFiles(local)
