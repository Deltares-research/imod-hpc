"""
Translate between local paths and cluster paths of a shared drive.

On Deltares workstations ``P:\\project\\run`` is ``/p/project/run`` on the cluster.

A ``*`` in a local prefix stands for one part of a path (no ``/``): Windows resolves
``P:`` paths to the file server that holds the project, for example
``\\\\storage012.directory.intra\\project``, and all of them are ``/p`` on the
cluster, so ``//storage*.directory.intra/`` covers every server.
"""

import os
import re
from pathlib import Path, PurePosixPath


def _normalize(path: str | Path) -> str:
    return str(path).replace("\\", "/")


def _mount_pairs(mounts: dict[str, str]) -> list[tuple[str, str]]:
    pairs = [
        (_normalize(local).rstrip("/") + "/", remote.rstrip("/") + "/")
        for local, remote in mounts.items()
    ]
    # Longest prefix first, so that nested mounts win.
    return sorted(pairs, key=lambda pair: -len(pair[0]))


def _match(text: str, local: str) -> int | None:
    """
    Length of the local prefix ``local`` (ending in ``/``; ``*`` = one path part) at
    the start of ``text`` + "/", case-insensitive; None if it does not match.
    """
    pattern = "".join(
        "[^/]*" if part == "*" else re.escape(part) for part in re.split(r"(\*)", local)
    )
    found = re.match(pattern, text + "/", flags=re.IGNORECASE)
    return found.end() if found is not None else None


def mount_prefix(text: str | Path, mounts: dict[str, str]) -> str | None:
    """Return the local prefix of the mount a local path is in (its ``*`` filled in), None if none."""
    text = _normalize(text)
    for local, _ in _mount_pairs(mounts):
        n = _match(text, local)
        if n is not None:
            return (text + "/")[:n]
    return None


def cluster_prefix(text: str | Path, mounts: dict[str, str]) -> str | None:
    """
    Return the cluster prefix of the mount a cluster path is in, None if none.

    On the cluster itself (executor "local") scripts and projects have cluster
    paths, such as ``/p/project/build.py``: those are on the shared drive too.
    """
    text = _normalize(text) + "/"
    remotes = sorted({remote for _, remote in _mount_pairs(mounts)}, key=len)
    for remote in reversed(remotes):  # longest first, so that nested mounts win
        if text.startswith(remote):
            return remote
    return None


def _mounted(text: str, mounts: dict[str, str]) -> str | None:
    """Return the cluster path of an absolute local path, None if not in a mount."""
    text = _normalize(text)
    for local, remote in _mount_pairs(mounts):
        n = _match(text, local)
        if n is not None:
            rest = text[n:] if len(text) >= n else ""
            return remote + rest
    return None


def to_remote(path: str | Path, mounts: dict[str, str]) -> PurePosixPath | None:
    """
    Return the cluster path of a local path.

    Parameters
    ----------
    path : str or Path
        Local path. Relative paths are taken from the current directory.
    mounts : dict of str to str
        Local prefix to cluster prefix, for example ``{"P:/": "/p/"}``. Prefixes
        are compared case-insensitively; ``*`` in a local prefix is one path part.

    Returns
    -------
    PurePosixPath or None
        None if the path is not inside a mount.
    """
    text = _normalize(path)
    if not text.startswith("/"):
        text = _normalize(Path(path).absolute())
    found = _mounted(text, mounts)
    return PurePosixPath(found) if found is not None else None


def to_local(path: str | PurePosixPath, mounts: dict[str, str]) -> Path | None:
    """
    Return the local path of a cluster path.

    Parameters
    ----------
    path : str or PurePosixPath
        Cluster path.
    mounts : dict of str to str
        Local prefix to cluster prefix, as for :func:`to_remote`.

    Returns
    -------
    Path or None
        None if the path is not inside a mount.
    """
    text = str(path)
    # Longest cluster prefix first; of equal ones the shortest local prefix, so
    # that a drive letter (P:/) wins over its UNC path.
    pairs = sorted(_mount_pairs(mounts), key=lambda pair: (-len(pair[1]), len(pair[0])))
    for local, remote in pairs:
        if "*" in local:  # a pattern names no single local folder
            continue
        if (text + "/").startswith(remote):
            rest = text[len(remote) :] if len(text) >= len(remote) else ""
            return Path(local + rest)
    return None


def path(path: str | Path, mounts: dict[str, str] | None = None) -> Path:
    """
    Return a path as seen from the machine the code runs on.

    Use it in a script that runs on the workstation and on the cluster (see
    :func:`imod_hpc.submit_python`): on the cluster ``P:/project/data.nc`` becomes
    ``/p/project/data.nc``; on Windows, and for paths outside a mount, the path
    is returned unchanged.

    Parameters
    ----------
    path : str or Path
    mounts : dict of str to str, optional
        Local prefix to cluster prefix; defaults to ``[paths] mounts`` of the
        settings.

    Returns
    -------
    Path

    Examples
    --------
    >>> heads = imod.idf.open(imod_hpc.path("P:/project/heads/*.idf"))
    """
    if os.name == "nt":
        return Path(path)
    if mounts is None:
        from imod_hpc.config import load_config

        mounts = load_config().paths["mounts"]
    found = _mounted(str(path), mounts)
    return Path(found) if found is not None else Path(path)
