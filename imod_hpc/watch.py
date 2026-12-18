"""
Watch your jobs: a screen that refreshes, with what each pending job waits for and
when it is expected to start, and how far each running job is.

From the command line: ``imod-hpc watch``, or ``imod-hpc watch --window`` for a
window of its own (Windows).
"""

import os
import shutil
import subprocess
import sys
import time
from datetime import datetime

from imod_hpc.cluster import FINAL_STATES, Cluster
from imod_hpc.config import Config
from imod_hpc.jobs import Job, _cluster, _describe_progress

_INDENT = " " * 10


def _clear() -> None:
    os.system("cls" if os.name == "nt" else "clear")


def _fit(text: str, width: int) -> str:
    return text if len(text) <= width else text[: width - 3] + "..."


def rows(
    job_id: str, details: dict[str, str], job: Job | None, lines: int = 1
) -> list[str]:
    """
    Return the lines of one job on the watch screen.

    Parameters
    ----------
    job_id : str
    details : dict
        :meth:`imod_hpc.Cluster.details` of the job.
    job : Job, optional
        For the progress and the log; None if its folder cannot be seen.
    lines : int
        Last lines of the log to show (not for a pending job).

    Returns
    -------
    list of str
    """
    if not details:
        return [f"{job_id:>8}  (unknown to the cluster)"]
    state = details["state"]
    text = f"{job_id:>8}  {_fit(details['name'], 28):28}  {state:10}"
    if details["partition"]:
        text += f"  {details['partition']}, {details['cores']} cores"
    found = [text]
    if state == "PENDING":
        waiting = details["reason"] or "-"
        if details["start"]:
            waiting += f", expected start {details['start'].replace('T', ' ')[:16]}"
        return found + [f"{_INDENT}waiting  {waiting}"]
    if details["elapsed"]:
        found.append(f"{_INDENT}time     {details['elapsed']} of {details['limit']}")
    if job is None:
        return found
    done = job._safe_progress()
    if done is not None:
        found.append(f"{_INDENT}progress {_describe_progress(done, job, details)}")
    if lines:
        found += [f"{_INDENT}| {line}" for line in job.log(lines).splitlines()]
    return found
    done = job._safe_progress()
    if done is not None:
        found.append(f"{_INDENT}progress {_describe_progress(done, job, details)}")
    if lines:
        found += [f"{_INDENT}| {line}" for line in job.log(lines).splitlines()]
    return found


def watch(
    job_ids: list[str] | None = None,
    interval: float | None = None,
    cluster: Cluster | Config | None = None,
    lines: int = 1,
    until_done: bool = False,
    clear: bool = True,
) -> None:
    """
    Show your jobs on a screen that refreshes, until Ctrl-C.

    Pending jobs show why they wait and Slurm's expected start; running jobs the
    time used, the progress of a MODFLOW 6 run and about how long it still takes,
    and the last lines of their log. Jobs that leave the queue stay on the screen
    with their final state. Changes of state are listed at the bottom.

    Parameters
    ----------
    job_ids : list of str, optional
        The jobs to watch; default all your jobs in the queue, also those
        submitted while watching.
    interval : float, optional
        Seconds between refreshes; defaults to ``[wait] poll_seconds``.
    cluster : Cluster or Config, optional
    lines : int
        Last lines of the log to show of each job that started.
    until_done : bool
        Return when all watched jobs are over.
    clear : bool
        Clear the screen before each refresh.
    """
    runner = _cluster(cluster, {})
    poll = interval or runner.config.wait.get("poll_seconds", 30)
    wanted = list(job_ids) if job_ids else None
    seen: dict[str, dict[str, str]] = {}
    jobs: dict[str, Job | None] = {}
    final: dict[str, list[str]] = {}  # rows of jobs that are over, shown as they were
    events: list[str] = []
    if clear and os.name == "nt":
        os.system("title imod-hpc watch")
    while True:
        queued = runner.queued()
        ids = wanted if wanted is not None else list(dict.fromkeys([*seen, *queued]))
        now = datetime.now()
        for job_id in ids:
            if job_id in final:
                continue
            details = queued.get(job_id) or runner.details(job_id)
            before = seen.get(job_id, {}).get("state")
            state = details.get("state")
            if before and state != before:
                events.append(f"{now:%H:%M} {job_id} {before} -> {state}")
            if job_id not in jobs or (state != before and details):
                # Again when the state changes: a log appears when a job starts.
                try:
                    jobs[job_id] = Job.from_details(job_id, details, runner)
                except ValueError:
                    jobs[job_id] = None
            seen[job_id] = details
            if not details or state in FINAL_STATES:
                final[job_id] = rows(job_id, details, jobs[job_id], lines)
        width = shutil.get_terminal_size().columns - 1
        screen = [
            f"imod-hpc watch  {now:%Y-%m-%d %H:%M:%S}, every {poll:g} s",
            "Ctrl-C stops watching; the jobs go on.",
            "",
        ]
        if not ids:
            screen.append("No jobs in the queue.")
        for job_id in ids:
            if job_id != ids[0]:
                screen.append("")
            screen += final.get(job_id) or rows(
                job_id, seen[job_id], jobs[job_id], lines
            )
        if events:
            screen += ["", "Changes:"] + [f"  {event}" for event in events[-8:]]
        if clear:
            _clear()
        print("\n".join(_fit(line, width) for line in screen), flush=True)
        if until_done and ids and all(job_id in final for job_id in ids):
            return
        time.sleep(poll)


def open_window(argv: list[str]) -> None:
    """
    Run the ``imod-hpc`` command line with ``argv`` in a new console window.

    Windows only. The window stays open after an error, until Enter.
    """
    if os.name != "nt":
        raise RuntimeError(
            "A new window works on Windows only: run imod-hpc watch in a terminal "
            "(in tmux or screen to keep it running)"
        )
    subprocess.Popen(
        [sys.executable, "-m", "imod_hpc.cli", *argv, "--keep-open"],
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
