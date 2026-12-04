"""Benchmark the receiver's modes against the publisher and plot the results.

For each mode it starts the receiver, then the publisher, lets them run for a
fixed time, stops both, and parses the receiver's once-a-second output.

    python3 bench.py                              # all modes, 10s each, 10k msg/s
    python3 bench.py --rate 50000 --duration 20 --cpu 3
    python3 bench.py --modes epoll spin
    python3 bench.py --drop-rate 0.01 --recover   # recover gaps over TCP

Writes to results/<timestamp>/:
    <mode>.log      raw receiver output
    seconds.csv     one row per mode per second of latency stats
    recovery.csv    one row per gap recovery (with --recover)
    summary.csv     one row per mode
    latency.png     the plot
"""

import argparse
import csv
import os
import re
import signal
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
MODES = ["blocking", "epoll", "spin"]
STATS = ["min", "avg", "p50", "p99", "p99.9", "max"]

# fixed colour per mode (categorical slots 1-3), so a mode keeps its colour
# whichever subset is run
COLORS = {"blocking": "#257de0", "epoll": "#f47230", "spin": "#00b894"}
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"

LAT_RE = re.compile(
    r"latency us: min ([\d.]+) avg ([\d.]+) p50 ([\d.]+) p99 ([\d.]+) "
    r"p99\.9 ([\d.]+) max ([\d.]+)"
)
RECV_RE = re.compile(r"received (\d+) msgs")
GAP_RE = re.compile(r"\((\d+) missing\)")
RECOVERED_RE = re.compile(r"recovered (\d+) of \d+ .* in ([\d.]+) us")
RTT_STATS = ["p50", "p99", "max"]


def run_mode(mode, args, outdir):
    """Run one receiver mode.

    Returns (per-second rows, missing, recovered, recovery times in us, cpu %).
    """
    # line-buffer the receiver's stdout, otherwise output still in the stdio
    # buffer is lost when we kill it
    cmd = ["stdbuf", "-oL"]
    if args.cpu is not None:
        cmd += ["taskset", "-c", str(args.cpu)]
    cmd += [str(ROOT / "build/receiver"), "--mode", mode, "--iface", args.iface]
    if args.recover:
        # the publisher serves recovery on the interface it multicasts on
        cmd += ["--recover", args.iface]

    pub_cmd = [str(ROOT / "build/publisher"), "--iface", args.iface]
    if args.drop_rate:
        pub_cmd += ["--drop-rate", str(args.drop_rate)]
    pub_cmd.append(str(args.rate))

    log_path = outdir / f"{mode}.log"
    with open(log_path, "w") as log:
        recv = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        start = time.monotonic()  # for CPU %, over the receiver's lifetime
        time.sleep(0.5)  # let it join the group before anything is sent
        pub = subprocess.Popen(pub_cmd)
        try:
            time.sleep(args.duration)
        finally:
            pub.send_signal(signal.SIGINT)
            pub.wait()
        # the receiver prints the last second on its next wakeup (<= 1s idle
        # timeout), so give it a moment before stopping it
        time.sleep(1.5)
        wall = time.monotonic() - start
        recv.send_signal(signal.SIGINT)
        _, status, ru = os.wait4(recv.pid, 0)
        recv.returncode = os.waitstatus_to_exitcode(status)

    cpu_pct = 100 * (ru.ru_utime + ru.ru_stime) / wall

    rows, missing, recovered, rtts, count = [], 0, 0, [], None
    for line in log_path.read_text().splitlines():
        if m := RECV_RE.search(line):
            count = int(m.group(1))
        elif m := LAT_RE.search(line):
            rows.append([count] + [float(x) for x in m.groups()])
        elif m := GAP_RE.search(line):
            missing += int(m.group(1))
        elif m := RECOVERED_RE.search(line):
            recovered += int(m.group(1))
            rtts.append(float(m.group(2)))

    # the first and last windows are partial seconds; drop them
    rows = rows[1:-1]
    if not rows:
        sys.exit(
            f"{mode}: no complete one-second windows in {log_path}; "
            "try a longer --duration"
        )
    return rows, missing, recovered, rtts, cpu_pct


def log_axis(ax, vals):
    """Plain numbers (5, 10, 1000) on a log axis instead of 10^n notation, with
    ticks at 1-2-5 steps so an axis spanning under a decade still has labels.
    The limits snap out to the nearest 1-2-5 step past the data, so the
    shortest and tallest bars both sit between labelled ticks."""
    import math

    from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

    steps = [m * 10**e for e in range(-3, 9) for m in (1, 2, 5)]
    lo = max(x for x in steps if x <= min(vals))
    hi = min(x for x in steps if x >= max(vals))
    if math.isclose(hi, max(vals)):
        hi = steps[steps.index(hi) + 1]  # leave room above a bar that hits a tick
    ax.set_yscale("log")
    ax.set_ylim(lo, hi)
    ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.yaxis.set_minor_formatter(NullFormatter())
    ax.grid(axis="y", color=GRID, linewidth=0.8, zorder=0)
    ax.tick_params(length=0)


def pctl(vals, p):
    """Nearest-rank percentile, the same as the receiver's."""
    vals = sorted(vals)
    return vals[round(p / 100 * (len(vals) - 1))]


def plot_rtt(ax, results):
    """How long each gap recovery took, from sending the request to having
    every missing message back. Pooled over the whole run, not per second:
    there are only a few recoveries a second."""
    modes = [m for m in results if results[m]["rtts"]]
    width = 0.8 / len(modes)
    all_vals = []
    for i, mode in enumerate(modes):
        rtts = results[mode]["rtts"]
        vals = [max(rtts) if s == "max" else pctl(rtts, float(s[1:])) for s in RTT_STATS]
        all_vals += vals
        xs = [k + (i - (len(modes) - 1) / 2) * width for k in range(len(RTT_STATS))]
        ax.bar(xs, vals, width * 0.92, color=COLORS[mode], label=mode, zorder=2)
    log_axis(ax, all_vals)
    ax.set_xticks(range(len(RTT_STATS)), RTT_STATS)
    ax.set_ylabel("round trip (µs, log scale)")
    n = sum(len(results[m]["rtts"]) for m in modes)
    ax.set_title(f"Gap recovery round trip ({n} recoveries)", loc="left", fontsize=11)
    # the first request also opens the TCP connection, which is what sets max
    ax.text(
        0,
        -0.12,
        "max includes the one-time TCP connect",
        transform=ax.transAxes,
        color=TEXT_2,
        fontsize=9,
    )


def plot(results, args, path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "font.size": 10,
            "text.color": TEXT,
            "axes.labelcolor": TEXT_2,
            "axes.edgecolor": GRID,
            "xtick.color": TEXT_2,
            "ytick.color": TEXT_2,
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )
    has_rtt = args.recover and any(r["rtts"] for r in results.values())
    if has_rtt:
        fig, (bars, rtt) = plt.subplots(
            1, 2, figsize=(13, 5), gridspec_kw={"width_ratios": [5, 3]}
        )
    else:
        fig, bars = plt.subplots(figsize=(9, 5))

    modes = list(results)
    # max is left off the plot: one stray packet sets it, and it squashes the
    # other bars on the log scale. It is still in the CSVs.
    stats = [s for s in STATS if s != "max"]

    # each percentile, median across the per-second windows
    width = 0.8 / len(modes)
    all_vals = []
    for i, mode in enumerate(modes):
        rows = results[mode]["rows"]
        vals = [statistics.median(r[1 + j] for r in rows) for j in range(len(stats))]
        all_vals += vals
        xs = [k + (i - (len(modes) - 1) / 2) * width for k in range(len(stats))]
        bars.bar(xs, vals, width * 0.92, color=COLORS[mode], label=mode, zorder=2)
    log_axis(bars, all_vals)
    bars.set_xticks(range(len(stats)), stats)
    bars.set_ylabel("latency (µs, log scale)")
    bars.set_title(
        "Latency by percentile (median of 1s windows)", loc="left", fontsize=11
    )
    bars.legend(frameon=False, loc="upper left")

    pinned = f", receiver pinned to CPU {args.cpu}" if args.cpu is not None else ""
    if args.drop_rate:
        pinned += f", {args.drop_rate:g} drop rate"
        if args.recover:
            pinned += " with TCP recovery"
    fig.suptitle(
        f"Receiver modes at {args.rate} msg/s requested, "
        f"{args.duration}s each{pinned}",
        x=0.01,
        ha="left",
        fontsize=12,
        fontweight="bold",
    )
    if has_rtt:
        plot_rtt(rtt, results)
    fig.tight_layout()
    fig.savefig(path, dpi=150)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    ap.add_argument(
        "--rate", type=int, default=10000, help="publisher msgs/sec (default 10000)"
    )
    ap.add_argument(
        "--duration", type=int, default=10, help="seconds to run each mode (default 10)"
    )
    ap.add_argument(
        "--drop-rate", type=float, default=0.0, help="passed through to the publisher"
    )
    ap.add_argument(
        "--recover",
        action="store_true",
        help="have the receiver fetch gaps from the publisher over TCP",
    )
    ap.add_argument(
        "--iface",
        default="127.0.0.1",
        help="IPv4 address of the interface to multicast on (default 127.0.0.1)",
    )
    ap.add_argument(
        "--cpu", type=int, help="pin the receiver to this CPU (recommended for spin)"
    )
    ap.add_argument(
        "--out", type=Path, help="output directory (default results/<timestamp>)"
    )
    args = ap.parse_args()

    outdir = args.out or ROOT / "results" / datetime.now().strftime("%Y%m%d-%H%M%S")
    outdir.mkdir(parents=True, exist_ok=True)

    subprocess.run(["make", "-s", "-C", str(ROOT)], check=True)

    results = {}
    for mode in args.modes:
        print(f"running {mode} for {args.duration}s...", flush=True)
        rows, missing, recovered, rtts, cpu = run_mode(mode, args, outdir)
        results[mode] = {
            "rows": rows,
            "missing": missing,
            "recovered": recovered,
            "rtts": rtts,
            "cpu": cpu,
        }

    with open(outdir / "seconds.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["mode", "second", "msgs"] + [f"{s}_us" for s in STATS])
        for mode, r in results.items():
            for i, row in enumerate(r["rows"], 1):
                w.writerow([mode, i] + row)

    header = ["mode", "msgs_per_sec", "missing", "recovered", "cpu_pct"] + [f"{s}_us" for s in STATS]
    summary = []
    for mode, r in results.items():
        rows = r["rows"]
        summary.append(
            [
                mode,
                round(statistics.mean(x[0] for x in rows)),
                r["missing"],
                r["recovered"],
                round(r["cpu"], 1),
            ]
            + [
                round(statistics.median(x[1 + j] for x in rows), 1)
                for j in range(len(STATS))
            ]
        )
    if args.recover:
        with open(outdir / "recovery.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["mode", "n", "round_trip_us"])
            for mode, r in results.items():
                for i, t in enumerate(r["rtts"], 1):
                    w.writerow([mode, i, t])

    with open(outdir / "summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(summary)

    print()
    print("".join(f"{h:>14}" for h in header))
    for row in summary:
        print("".join(f"{v:>14}" for v in row))
    print("\nlatency columns are medians of the per-second values")

    try:
        plot(results, args, outdir / "latency.png")
        print(f"\nresults in {outdir}")
    except ImportError:
        print(
            f"\nmatplotlib not installed, skipped the plot; " f"results in {outdir}",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
