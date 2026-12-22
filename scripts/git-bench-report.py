#!/usr/bin/env python3
"""Splits a hopsfs-mount log by the steps of a git-bench.sh run.

Usage: git-bench-report.py [--top N] [--run RUN_ID] <mount log>

The mount must have run with --logLevel debug: backend calls log their
duration only at that level. For each step the report gives the time between
its marker and the next one, then one row per kind of log line: how many
there were and, where the lines carry a duration, their sum. Lines are
grouped by operation and message, with numbers in the message replaced by N.

Without --run, the last run in the log is reported.
"""

import argparse
import collections
import datetime
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")
LINE = re.compile(r"^(\w{3} +\d+ \d\d:\d\d:\d\d\.\d{3}) +\[(\w+)\] +(.*)$")
FIELD = re.compile(r"\[(\w+):([^\]]*)\] ?")
MARKER = re.compile(r"/\.git-bench\.([^./]+)\.([\w-]+)$")
NUMBER = re.compile(r"\d+(\.\d+)?")
DURATION = re.compile(r"^([\d.]+)(ns|µs|us|ms|s)$")
MILLIS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1000.0}


def parse(line):
    """Returns (time, fields, message), or None for a line in another format."""
    match = LINE.match(ANSI.sub("", line.rstrip("\n")))
    if not match:
        return None
    # The log has no year; steps of one run are compared with each other only.
    when = datetime.datetime.strptime(match.group(1), "%b %d %H:%M:%S.%f")
    rest = match.group(3)
    fields = {}
    while True:
        field = FIELD.match(rest)
        if not field:
            break
        fields[field.group(1)] = field.group(2)
        rest = rest[field.end():]
    return when, fields, rest.strip()


def millis(value):
    match = DURATION.match(value)
    return float(match.group(1)) * MILLIS[match.group(2)] if match else None


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("log")
    parser.add_argument("--top", type=int, default=12, help="rows per step (default 12)")
    parser.add_argument("--run", help="run id, the first column of git-bench.sh's output")
    args = parser.parse_args()

    # run id -> list of [step, start, end, {(op, message): [count, millis]}]
    runs = collections.OrderedDict()
    current = None
    with open(args.log, errors="replace") as log:
        for line in log:
            parsed = parse(line)
            if parsed is None:
                continue
            when, fields, message = parsed
            marker = MARKER.search(fields.get("path", ""))
            if marker:
                # Each marker is logged twice, by the backend call and by the lookup.
                if fields.get("op") != "stat":
                    continue
                if current is not None:
                    current[2] = when
                current = [marker.group(2), when, when, collections.defaultdict(lambda: [0, 0.0])]
                runs.setdefault(marker.group(1), []).append(current)
                continue
            if current is None:
                continue
            current[2] = when
            row = current[3][(fields.get("op", ""), NUMBER.sub("N", message))]
            row[0] += 1
            row[1] += millis(fields.get("duration", "")) or 0.0

    if not runs:
        sys.exit("no git-bench markers in %s" % args.log)
    run = args.run or next(reversed(runs))
    if run not in runs:
        sys.exit("run %s not in %s; runs: %s" % (run, args.log, ", ".join(runs)))

    for step, start, end, rows in runs[run]:
        if step == "end":
            continue
        lines = sum(count for count, _ in rows.values())
        timed = sum(total for _, total in rows.values())
        print("== %s: %.3f s, %d log lines, %.3f s in timed backend calls"
              % (step, (end - start).total_seconds(), lines, timed / 1000))
        ranked = sorted(rows.items(), key=lambda item: (-item[1][1], -item[1][0]))
        for (op, message), (count, total) in ranked[:args.top]:
            print("  %7d  %10.1f ms  %-14s %s" % (count, total, op, message))
        print()


if __name__ == "__main__":
    main()
