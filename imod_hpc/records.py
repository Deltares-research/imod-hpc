"""
Records of submitted jobs on this machine, by cluster and job id.

Job ids are unique on one cluster only. A record keeps what Slurm does not know:
the folder on this machine, the folder on the cluster, the file exchange, the log
and the job script. :meth:`imod_hpc.Job.from_id`, ``imod-hpc status``, ``log``,
``fetch`` and ``watch`` use it to find a job of an earlier session.

Records are kept in ``~/.imod-hpc/jobs`` for half a year.
"""

import json
import re
import time
from pathlib import Path
from typing import Any

KEEP_DAYS = 183


def directory() -> Path:
    return Path.home() / ".imod-hpc" / "jobs"


def _path(host: str, job_id: str) -> Path:
    return directory() / f"{re.sub(r'[^A-Za-z0-9_.-]', '_', host)}-{job_id}.json"


def save(host: str, job_id: str, record: dict[str, Any]) -> None:
    """Write the record of a job; remove records older than half a year."""
    folder = directory()
    try:
        folder.mkdir(parents=True, exist_ok=True)
        _path(host, job_id).write_text(json.dumps(record, indent=1))
        old = time.time() - KEEP_DAYS * 86400
        for path in folder.glob("*.json"):
            if path.stat().st_mtime < old:
                path.unlink(missing_ok=True)
    except OSError:  # a record is a convenience: never fail a job for it
        pass


def load(host: str, job_id: str) -> dict[str, Any] | None:
    """Return the record of a job, None if there is none."""
    path = _path(host, job_id)
    try:
        return dict(json.loads(path.read_text()))
    except (OSError, ValueError):
        return None
