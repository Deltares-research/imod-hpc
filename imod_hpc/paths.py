"""
Translate between local paths and cluster paths of a shared drive.

On Deltares workstations ``P:\\project\\run`` is ``/p/project/run`` on the cluster.
"""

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


def to_remote(path: str | Path, mounts: dict[str, str]) -> PurePosixPath | None:
    """
    Return the cluster path of a local path.

    Parameters
    ----------
    path : str or Path
        Local path. Relative paths are taken from the current directory.
    mounts : dict of str to str
        Local prefix to cluster prefix, for example ``{"P:/": "/p/"}``. Prefixes
        are compared case-insensitively.

    Returns
    -------
    PurePosixPath or None
        None if the path is not inside a mount.
    """
    text = _normalize(path)
    if not text.startswith("/"):
        text = _normalize(Path(path).absolute())
    for local, remote in _mount_pairs(mounts):
        if (text + "/").lower().startswith(local.lower()):
            rest = text[len(local) :] if len(text) >= len(local) else ""
            return PurePosixPath(remote + rest)
    return None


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
    pairs = sorted(_mount_pairs(mounts), key=lambda pair: -len(pair[1]))
    for local, remote in pairs:
        if (text + "/").startswith(remote):
            rest = text[len(remote) :] if len(text) >= len(remote) else ""
            return Path(local + rest)
    return None
