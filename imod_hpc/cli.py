"""
Command line: ``imod-hpc`` and the MODFLOW 6 stand-in ``imod-hpc-mf6``.

``imod-hpc-mf6`` behaves like the mf6 executable: run in a simulation folder, it
submits the simulation, waits, prints the job log and exits with 0 on success. Set
``MODFLOW6_EXECUTABLE=imod-hpc-mf6`` and every ``Modflow6Simulation.run()``, and
every script that starts ``mf6`` through that variable, runs on the cluster.
"""

import argparse
import sys
from pathlib import Path
from typing import Any

from imod_hpc import __version__
from imod_hpc.cluster import Cluster
from imod_hpc.config import list_profiles, load_config
from imod_hpc.jobs import Job, JobFailed, submit, submit_command
from imod_hpc.pythonjob import submit_python


def _settings(args: argparse.Namespace) -> dict[str, Any]:
    keys = ("partition", "time", "memory_gb", "account", "reference")
    return {
        key: getattr(args, key) for key in keys if getattr(args, key, None) is not None
    }


def _add_job_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--partition", help="Slurm partition, or 'auto'")
    parser.add_argument(
        "--time", help="time limit, days-hh:mm:ss, or 'auto' (estimated)"
    )
    parser.add_argument(
        "--reference", help="with --time auto: folder of a finished similar run"
    )
    parser.add_argument("--memory-gb", dest="memory_gb", type=float)
    parser.add_argument("--account")
    parser.add_argument("--after", help="start after this job id succeeded")
    parser.add_argument(
        "--wait", action="store_true", help="wait until the job is done"
    )
    parser.add_argument(
        "--follow",
        action="store_true",
        help="wait, and print the job log as it grows",
    )
    parser.add_argument("--config", help="extra settings file")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="imod-hpc", description=__doc__)
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--profile", help="settings profile, for example hal8 or hal9")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser(
        "check", help="health check: login, Slurm, partitions, modules, shared drive"
    )
    p.add_argument(
        "--dir", help="folder on the shared drive (default: [paths] staging)"
    )
    p.add_argument(
        "--submit", action="store_true", help="also run a small parallel MODFLOW job"
    )
    p.add_argument("--partition", default="test", help="partition of the test job")
    p.add_argument("--config")
    p = sub.add_parser("config", help="show the settings and where they come from")
    p.add_argument("--config")
    p = sub.add_parser("profiles", help="list the profiles")
    p.add_argument("--config")
    p = sub.add_parser("submit", help="run a written MODFLOW 6 simulation")
    p.add_argument("folder", nargs="?", default=".")
    p.add_argument("--ntasks", type=int, help="MPI processes (default: from mfsim.nam)")
    _add_job_arguments(p)
    p = sub.add_parser("command", help="run a shell command on a compute node")
    p.add_argument("command_line", help="the command, quoted")
    p.add_argument("--folder", default=".")
    p.add_argument("--cpus", type=int, default=1, help="cores")
    p.add_argument("--module", action="append", default=[], help="module to load")
    _add_job_arguments(p)
    p = sub.add_parser(
        "python",
        help="run a Python script on a node, in the project's pixi environment",
        description="Run a Python script on a compute node, for example a model "
        "build, in the pixi environment of its project. Options come before the "
        "script; everything after the script is passed to it. Paths on the shared "
        "drive (P:/...) are passed as cluster paths.",
    )
    p.add_argument("--cores", type=int, help="cores on one node (default 16)")
    p.add_argument("--project", help="pixi project (default: the script's)")
    p.add_argument("-e", "--environment", help="pixi environment")
    p.add_argument("--folder", help="folder to run in (default: the project)")
    _add_job_arguments(p)
    p.add_argument("script")
    p.add_argument("script_args", nargs=argparse.REMAINDER)
    p = sub.add_parser(
        "check-script",
        help="check a Python script for the cluster: what may fail, does it pay off",
    )
    p.add_argument("script")
    p.add_argument("--project", help="pixi project (default: the script's)")
    p.add_argument("--folder", help="folder it will run in (default: the project)")
    p.add_argument("--config")
    p = sub.add_parser(
        "estimate",
        help="estimate the run time and compare numbers of cores",
    )
    p.add_argument("folder", nargs="?", default=".")
    p.add_argument("--reference", help="folder of a finished run of a similar model")
    p.add_argument(
        "--target",
        type=float,
        default=24.0,
        help="hours the run may take at most: the fewest cores that fit (default 24)",
    )
    p.add_argument(
        "--max-cores",
        dest="max_cores",
        type=int,
        default=44,
        help="recommend at most this many cores (default 44: one node)",
    )
    p.add_argument(
        "--no-queue", dest="queue", action="store_false", help="do not read the queue"
    )
    p.add_argument("--config")
    p = sub.add_parser(
        "status",
        help="the queue, or of one job: state, time used, progress, end of its log",
    )
    p.add_argument("job_id", nargs="?")
    p.add_argument("--all", action="store_true", help="all users")
    p.add_argument(
        "-n", "--lines", type=int, default=10, help="lines of the log (default 10)"
    )
    p.add_argument("--config")
    p = sub.add_parser(
        "watch",
        help="a screen that refreshes: why pending jobs wait, how far running ones are",
    )
    p.add_argument("job_ids", nargs="*", help="default: all your jobs in the queue")
    p.add_argument(
        "--interval", type=float, help="seconds between refreshes ([wait] poll_seconds)"
    )
    p.add_argument(
        "-n", "--lines", type=int, default=1, help="last lines of each log (default 1)"
    )
    p.add_argument(
        "--until-done",
        dest="until_done",
        action="store_true",
        help="stop when all watched jobs are over",
    )
    p.add_argument("--window", action="store_true", help="in a new window (Windows)")
    p.add_argument(
        "--shortcut",
        action="store_true",
        help="put a shortcut on the desktop that opens this watch (Windows)",
    )
    p.add_argument(
        "--keep-open", dest="keep_open", action="store_true", help=argparse.SUPPRESS
    )
    p.add_argument("--config")
    p = sub.add_parser("log", help="the log of a job")
    p.add_argument("job_id")
    p.add_argument(
        "-n", "--lines", type=int, default=50, help="last lines (default 50, 0: all)"
    )
    p.add_argument(
        "-f",
        "--follow",
        action="store_true",
        help="go on printing as the log grows, until the job is over (Ctrl-C stops)",
    )
    p.add_argument("--config")
    p = sub.add_parser("cancel", help="cancel a job")
    p.add_argument("job_id")
    p.add_argument("--config")
    p = sub.add_parser(
        "fetch",
        help="bring the results of a job that is over to its folder (over ssh, staged)",
    )
    p.add_argument("job_id")
    p.add_argument(
        "--keep",
        action="store_true",
        help="keep the folder on the cluster, or the staging folder",
    )
    p.add_argument("--config")

    args = parser.parse_args(argv)
    if args.command == "profiles":
        print("\n".join(list_profiles(args.config)))
        return 0
    config = load_config(args.config, profile=args.profile)

    if args.command == "config":
        import pprint

        print(f"Profile: {config.profile}")
        print("Settings files:", ", ".join(config.sources) or "none (defaults)")
        pprint.pprint(config.data, sort_dicts=False)
        return 0

    if args.command == "check-script":
        from imod_hpc.scriptcheck import check_script

        report = check_script(
            args.script, args.project, args.folder, config.paths["mounts"]
        )
        print(report)
        return 0 if report.ok else 1

    if args.command == "watch":
        return _watch(args, argv, Cluster(config))

    cluster = Cluster(config)
    if args.command == "estimate":
        from imod_hpc.runtime import advise

        print(
            advise(
                Path(args.folder),
                args.reference,
                target_hours=args.target,
                max_cores=args.max_cores,
                cluster=cluster,
                queue=args.queue,
            )
        )
        return 0
    if args.command == "check":
        from imod_hpc.health import FAIL, check

        failed = False
        for result in check(cluster, args.dir, args.submit, args.partition):
            print(result, flush=True)
            failed = failed or result.status == FAIL
        return 1 if failed else 0
    if args.command == "status":
        if not args.job_id:
            print(cluster.queue(args.all))
            return 0
        try:
            print(Job.from_id(args.job_id, cluster).status(args.lines))
        except ValueError as error:  # unknown job, or a folder this machine cannot see
            print(f"{cluster.state(args.job_id)}\n{error}")
        return 0
    if args.command == "log":
        try:
            job = Job.from_id(args.job_id, cluster)
        except ValueError as error:
            print(error, file=sys.stderr)
            return 1
        if not args.follow:
            print(job.log(args.lines or None))
            return 0
        try:
            job.follow(lines=args.lines)
        except KeyboardInterrupt:
            pass
        return 0
    if args.command == "cancel":
        cluster.cancel(args.job_id)
        return 0
    if args.command == "fetch":
        try:
            job = Job.from_id(args.job_id, cluster)
            job.fetch(remove_staging=not args.keep)
        except (ValueError, JobFailed) as error:
            print(error, file=sys.stderr)
            return 1
        return 0

    if args.command == "python":
        job = submit_python(
            args.script,
            *args.script_args,
            project=args.project,
            environment=args.environment,
            cores=args.cores,
            folder=args.folder,
            cluster=cluster,
            after=args.after,
            **_settings(args),
        )
    elif args.command == "submit":
        job = submit(
            Path(args.folder),
            ntasks=args.ntasks,
            cluster=cluster,
            after=args.after,
            **_settings(args),
        )
    else:
        job = submit_command(
            args.command_line,
            Path(args.folder),
            cpus_per_task=args.cpus,
            modules=args.module,
            cluster=cluster,
            after=args.after,
            **_settings(args),
        )
    print(f"Submitted job {job.id} ({job.name}), log {job.log_location}")
    if args.wait or args.follow:
        try:
            job.wait(follow=args.follow)
        except JobFailed as error:
            print(error, file=sys.stderr)
            return 1
    return 0


def _watch(args: argparse.Namespace, argv: list[str] | None, cluster: Cluster) -> int:
    from imod_hpc.watch import make_shortcut, open_window, watch

    arguments = sys.argv[1:] if argv is None else argv
    if args.shortcut:
        path = make_shortcut(
            [arg for arg in arguments if arg not in ("--shortcut", "--window")]
        )
        print(f"Made {path}")
        return 0
    if args.window:
        open_window([arg for arg in arguments if arg != "--window"])
        return 0
    try:
        watch(
            args.job_ids or None,
            interval=args.interval,
            cluster=cluster,
            lines=args.lines,
            until_done=args.until_done,
        )
    except KeyboardInterrupt:
        return 0
    except Exception as error:
        if not args.keep_open:
            raise
        print(f"\nimod-hpc watch stopped: {error!r}", file=sys.stderr)
        input("Press Enter to close this window.")
        return 1
    if args.keep_open:
        input("\nAll jobs are over. Press Enter to close this window.")
    return 0


def main_mf6() -> int:
    """
    Stand-in for the mf6 executable: run the simulation in the current folder on the
    cluster and wait. Settings come from the settings files only.
    """
    args = sys.argv[1:]
    if any(arg in ("-v", "--version") for arg in args):
        print(f"imod-hpc-mf6 {__version__} (MODFLOW 6 on the cluster)")
        return 0
    # FloPy passes the simulation name file; MODFLOW 6 on the cluster reads mfsim.nam.
    others = [arg for arg in args if Path(arg).name.lower() != "mfsim.nam"]
    if others:
        print(
            f"imod-hpc-mf6: arguments not supported: {' '.join(others)}. A split "
            "simulation runs in parallel by itself: do not use FloPy's processors=.",
            file=sys.stderr,
        )
        return 2
    job = submit(Path.cwd())
    try:
        job.wait(verbose=False, check=False)
    except KeyboardInterrupt:
        return 130
    print(job.log(tail=None))
    if not job.ok:
        print(f"imod-hpc: job {job.id} ended {job.state()}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
