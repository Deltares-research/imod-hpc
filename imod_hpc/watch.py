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
from pathlib import Path

from imod_hpc.cluster import FINAL_STATES, UNREACHABLE, Cluster, unreachable
from imod_hpc.config import Config
from imod_hpc.jobs import Job, _cluster, _describe_progress, _time_used

ICON = Path(__file__).parent / "icons" / "imod-hpc.ico"
_INDENT = " " * 10
_FAILED_LINES = 6  # log lines of a job that failed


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
        Last lines of the log to show (not for a pending job; at least 6 of a
        job that failed).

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
        found.append(f"{_INDENT}time     {_time_used(details)}")
    if job is None:
        return found
    done = job._safe_progress()
    if done is not None:
        found.append(f"{_INDENT}progress {_describe_progress(done, job, details)}")
    if state not in ("RUNNING", "COMPLETED"):
        lines = max(lines, _FAILED_LINES)  # the error, not just the exit line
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
    ids: list[str] | None = None  # the jobs on the screen, after a first refresh
    cleared: set[str] = set()  # jobs that were over, taken off the screen
    trouble = ""
    if clear and os.name == "nt":
        os.system("title imod-hpc watch")
        _set_window_icon()
    while True:
        now = datetime.now()
        try:
            queued = runner.queued()
            found = [
                job_id
                for job_id in (
                    wanted if wanted is not None else dict.fromkeys([*seen, *queued])
                )
                if job_id not in cleared
            ]
            for job_id in found:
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
            ids, trouble = found, ""
        except UNREACHABLE as error:
            if ids is None:  # never reached: a setting is wrong, not the network
                raise
            # A slow or lost connection: keep the last screen and try again.
            trouble = (
                f"{now:%H:%M:%S} could not reach the cluster "
                f"({unreachable(error)}), trying again"
            )
        width = shutil.get_terminal_size().columns - 1
        screen = [
            f"imod-hpc watch  {now:%Y-%m-%d %H:%M:%S}, every {poll:g} s",
            "Ctrl-C stops watching; the jobs go on. C clears the jobs that are over.",
            *([trouble] if trouble else []),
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
        over = all(job_id in final for job_id in ids)
        if until_done and over and (ids or cleared):
            return
        if _pause(poll) == "c":
            # Off the screen: the changes, and the jobs that are over.
            events.clear()
            cleared.update(final)
            for job_id in final:
                seen.pop(job_id, None)
                jobs.pop(job_id, None)
            final.clear()
            ids = [job_id for job_id in ids if job_id not in cleared]


def _pause(seconds: float) -> str:
    """
    Sleep, and return the key pressed meanwhile, in lower case: "" if none, or if
    there is no keyboard (input from a file or a pipe).
    """
    if not sys.stdin.isatty():
        time.sleep(seconds)
        return ""
    if sys.platform == "win32":
        import msvcrt

        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if msvcrt.kbhit():
                return msvcrt.getwch().lower()
            time.sleep(0.1)
        return ""
    else:
        import select
        import termios
        import tty

        old = termios.tcgetattr(sys.stdin)
        try:
            tty.setcbreak(sys.stdin)  # a key counts without Enter
            ready, _, _ = select.select([sys.stdin], [], [], seconds)
            return sys.stdin.read(1).lower() if ready else ""
        finally:
            termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old)


def make_shortcut(argv: list[str], folder: Path | None = None) -> Path:
    """
    Put a shortcut "imod-hpc watch" with the watch icon on the desktop, or in
    ``folder``, that runs the ``imod-hpc`` command line with ``argv`` in a window of
    its own. Windows only.

    Returns
    -------
    Path
        The shortcut.
    """
    if os.name != "nt":
        raise RuntimeError("A desktop shortcut works on Windows only")
    command = _window_command(argv)
    # Values through the environment: no quoting of paths in PowerShell code.
    env = {
        **os.environ,
        "IMODHPC_FOLDER": str(folder or ""),
        "IMODHPC_TARGET": command[0],
        "IMODHPC_ARGUMENTS": subprocess.list2cmdline(command[1:]),
        "IMODHPC_WORKDIR": os.getcwd(),
        "IMODHPC_ICON": str(ICON),
    }
    script = (
        "$folder = $env:IMODHPC_FOLDER;"
        "if (-not $folder) { $folder = [Environment]::GetFolderPath('Desktop') };"
        "$path = Join-Path $folder 'imod-hpc watch.lnk';"
        "$link = (New-Object -ComObject WScript.Shell).CreateShortcut($path);"
        "$link.TargetPath = $env:IMODHPC_TARGET;"
        "$link.Arguments = $env:IMODHPC_ARGUMENTS;"
        "$link.WorkingDirectory = $env:IMODHPC_WORKDIR;"
        "$link.IconLocation = $env:IMODHPC_ICON;"
        "$link.Description = 'Watch your jobs on the cluster';"
        "$link.Save();"
        "$path"
    )
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Could not make the shortcut:\n{result.stderr.strip()}")
    return Path(result.stdout.strip())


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
    subprocess.Popen(_window_command(argv), creationflags=subprocess.CREATE_NEW_CONSOLE)


def _window_command(argv: list[str]) -> list[str]:
    """
    Return the command that runs the ``imod-hpc`` command line with ``argv`` in a
    window of its own.

    In the classic console (conhost), not in Windows Terminal: only there does the
    window show the imod-hpc icon in the taskbar.
    """
    command = [sys.executable, "-m", "imod_hpc.cli", *argv, "--keep-open"]
    root = os.environ.get("SystemRoot", r"C:\Windows")
    conhost = Path(root) / "System32" / "conhost.exe"
    return [str(conhost), *command] if conhost.exists() else command


def _set_window_icon() -> None:
    """Give the console window the imod-hpc icon, if it has a window of its own."""
    import ctypes
    from ctypes import wintypes

    try:
        user32 = ctypes.WinDLL("user32")
        kernel32 = ctypes.WinDLL("kernel32")
        kernel32.GetConsoleWindow.restype = wintypes.HWND
        user32.LoadImageW.restype = wintypes.HANDLE
        user32.LoadImageW.argtypes = [
            wintypes.HINSTANCE,
            wintypes.LPCWSTR,
            wintypes.UINT,
            ctypes.c_int,
            ctypes.c_int,
            wintypes.UINT,
        ]
        user32.SendMessageW.argtypes = [
            wintypes.HWND,
            wintypes.UINT,
            wintypes.WPARAM,
            wintypes.LPARAM,
        ]
        window = kernel32.GetConsoleWindow()
        if not window:
            return
        # ICON_SMALL (title bar) and ICON_BIG (taskbar, Alt-Tab), each in its size.
        for which, metric in ((0, 49), (1, 11)):  # SM_CXSMICON, SM_CXICON
            size = user32.GetSystemMetrics(metric)
            # IMAGE_ICON, LR_LOADFROMFILE
            icon = user32.LoadImageW(None, str(ICON), 1, size, size, 0x10)
            if icon:
                user32.SendMessageW(window, 0x80, which, icon)  # WM_SETICON
    except (OSError, AttributeError):
        pass  # no icon: the watch works as well
