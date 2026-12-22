#!/usr/bin/env python3
"""Print a runner sizing table from the resource annotations of past workflow runs.

Reads the `job-resource-summary` notice written by scripts/ci/job_resource_summary.sh.
Falls back to the runs-on "Over-provisioned" annotation for jobs that have no notice.
Needs the gh CLI with read access to the repository.

Examples:
  resource_usage_report.py --workflow "Canton Build Required" --branch main --limit 15
  resource_usage_report.py --run-ids 123,456
"""

import argparse
import json
import re
import statistics
import subprocess
import sys
from collections import defaultdict, namedtuple
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

REPO = "DACH-NY/canton"
NOTICE_TITLE = "job-resource-summary"
NOTICE_MISSING_TITLE = "job-resource-summary-missing"
# Runner classes of the da-ci cluster as (CPU, RAM in GiB).
CLASSES = [(1, 3), (2, 7), (4, 15), (8, 30), (16, 60), (32, 120)]
# Peak RAM needs this much room, because the sample is a peak of few runs.
RAM_HEADROOM = 1.5
# The average CPU hides short parallel bursts, so it gets more room than a measured peak.
CPU_AVG_HEADROOM = 3.0
CPU_PEAK_HEADROOM = 1.25
# A job that the cgroup throttled for this share of its periods needs its class kept or raised.
THROTTLE_LIMIT_PCT = 5.0

NOTES = (
    "Only jobs with a resource annotation appear. The idle annotation covers jobs below "
    "15% of their class only, and runs-on skips very short jobs. "
    "Peak RAM is a cgroup high-water mark and includes page cache. "
    "RAM from the idle annotation is a lower bound, because it uses the nominal class size. "
    "Avg CPU is the pod average and hides bursts, so it gets 3x headroom. "
    "Peak CPU comes from the idle annotation only. "
    "Jobs killed by the runner or by an out-of-memory kill write no annotation, so the "
    "biggest jobs can be missing. The figures cover the runner container and not sidecars "
    "such as a Postgres container."
)
_LABEL_RE = re.compile(r"(\d+)cpu-(\d+)gb")
_IDLE_RE = re.compile(r"idle at peak: ([\d.]+)m CPU, ([\d.]+) (GiB|MiB) RAM")


def parse_annotation(title, message, cpu_class, ram_class):
    """Return peak_ram_gib and avg_cpu (None if unknown) for one annotation, or None."""
    if title == NOTICE_TITLE:
        data = {}
        for pair in (message or "").split():
            key, _, value = pair.partition("=")
            try:
                data[key] = float(value)
            except ValueError:
                # silent-ok: "null" and masked values stay unknown, the other fields still count
                data[key] = None
        return {
            "peak_ram_gib": data.get("peak_ram_gib"),
            "avg_cpu": data.get("avg_cpu"),
            "cpu_seconds": data.get("cpu_seconds"),
            "throttled_pct": data.get("throttled_pct"),
        }
    match = _IDLE_RE.search(message or "")
    if match:
        idle_ram = float(match.group(2)) / (1 if match.group(3) == "GiB" else 1024)
        return {
            "peak_ram_gib": ram_class - idle_ram,
            "avg_cpu": None,
            "peak_cpu": cpu_class - float(match.group(1)) / 1000,
        }
    return None


def suggest_class(peak_ram_gib, avg_cpu, peak_cpu=None, throttled_pct=None, current_cpu=None):
    """Return the smallest class with room for the peak RAM and the measured CPU.

    A job that was barely throttled has shown that its current class has enough CPU.
    The headroom factors then must not ask for more CPU than that class has.
    """
    if throttled_pct is not None and throttled_pct >= THROTTLE_LIMIT_PCT:
        return "keep class (CPU throttled)"
    need_ram = peak_ram_gib * RAM_HEADROOM
    need_cpu = max((avg_cpu or 0) * CPU_AVG_HEADROOM, (peak_cpu or 0) * CPU_PEAK_HEADROOM)
    if throttled_pct is not None and current_cpu:
        need_cpu = min(need_cpu, current_cpu)
    note = " (CPU unknown)" if avg_cpu is None and peak_cpu is None else ""
    for cpu, ram in CLASSES:
        if ram >= need_ram and cpu >= need_cpu:
            return f"{cpu:02d}cpu-{ram:03d}gb{note}"
    return "larger than 32cpu"


def _class_cpu(label):
    match = _LABEL_RE.search(label or "")
    return int(match.group(1)) if match else None


def base_name(job_name):
    """Drop the matrix suffix, so the shards of one job are one row."""
    return re.sub(r" \(.*$", "", job_name)


def aggregate(samples):
    """Group (job, class, peak_ram_gib, avg_cpu, peak_cpu, throttled_pct) into one row per job and class."""
    groups = defaultdict(list)
    for job, cls, *values in samples:
        groups[(job, cls)].append(values)
    rows = []
    for (job, cls), values in groups.items():
        rams = [v[0] for v in values]

        def top(index):
            found = [v[index] for v in values if v[index] is not None]
            return max(found) if found else None

        avg_cpu, peak_cpu, throttled = top(1), top(2), top(3)
        rows.append(
            {
                "job": job,
                "class": cls,
                "runs": len(values),
                "ram_median": statistics.median(rams),
                "ram_max": max(rams),
                "avg_cpu_max": avg_cpu,
                "peak_cpu_max": peak_cpu,
                "throttled_max": throttled,
                "suggested": suggest_class(
                    max(rams), avg_cpu, peak_cpu, throttled, _class_cpu(cls)
                ),
            }
        )
    return sorted(rows, key=lambda r: (-r["ram_max"], r["job"]))


NO_DATA_SUFFIX = " (failed or killed, no data)"
FAILED_CONCLUSIONS = ("failure", "cancelled", "timed_out")


def no_data_rows(jobs):
    """Return one row per job and class for failed jobs that wrote no annotation.

    A job killed by an out-of-memory kill of the pod writes nothing. These are often the
    biggest jobs, so the table must show that they exist and that their class is unproven.
    """
    counts = defaultdict(int)
    for job, cls in jobs:
        counts[(job, cls)] += 1
    return [
        {
            "job": job + NO_DATA_SUFFIX,
            "class": cls,
            "runs": runs,
            "ram_median": None,
            "ram_max": None,
            "avg_cpu_max": None,
            "peak_cpu_max": None,
            "throttled_max": None,
            "suggested": "keep class (no data)",
        }
        for (job, cls), runs in sorted(counts.items())
    ]


def format_table(rows):
    lines = [
        "| Job | Class | Samples | RAM median GiB | RAM max GiB | Avg CPU max | Peak CPU max "
        "| Throttled % max | Suggested |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]

    def cell(value, fmt):
        return "-" if value is None else format(value, fmt)

    for r in rows:
        lines.append(
            f"| {r['job']} | {r['class']} | {r['runs']} | {cell(r['ram_median'], '.1f')} "
            f"| {cell(r['ram_max'], '.1f')} | {cell(r['avg_cpu_max'], '.1f')} "
            f"| {cell(r['peak_cpu_max'], '.1f')} | {cell(r['throttled_max'], '.0f')} "
            f"| {r['suggested']} |"
        )
    return "\n".join(lines)


def _gh(*args):
    proc = subprocess.run(["gh", "api", *args], capture_output=True, text=True)
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    try:
        return json.loads(proc.stdout)
    except ValueError:
        # silent-ok: a partial response counts as a failed request, which the skip counters show
        return None


def _run_ids(workflow, branch, limit):
    proc = subprocess.run(
        ["gh", "run", "list", "-R", REPO, "-w", workflow, "-b", branch, "-L", str(limit)]
        + ["-s", "completed", "--json", "databaseId", "-q", ".[].databaseId"],
        capture_output=True,
        text=True,
        check=True,
    )
    return [int(x) for x in proc.stdout.split()]


def _annotations(job_id):
    """Return all annotations of a job, or None if a request failed."""
    found, page = [], 1
    while True:
        data = _gh(f"repos/{REPO}/check-runs/{job_id}/annotations?per_page=100&page={page}")
        if data is None:
            return None
        found += data
        if len(data) < 100:
            return found
        page += 1


def _jobs(run_id):
    jobs, page = [], 1
    while True:
        data = _gh(f"repos/{REPO}/actions/runs/{run_id}/jobs?per_page=100&page={page}")
        if data is None:
            return None
        jobs += data["jobs"]
        if len(data["jobs"]) < 100:
            return jobs
        page += 1


def _duration_seconds(job):
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    try:
        start = datetime.strptime(job["started_at"], fmt)
        end = datetime.strptime(job["completed_at"], fmt)
    except (KeyError, TypeError, ValueError):
        # silent-ok: without job timestamps the pod average from the annotation is used
        return None
    return (end - start).total_seconds()


def _average_cpu(parsed, job):
    """CPU time over the job duration, which leaves out the pod start-up before the job."""
    duration = _duration_seconds(job)
    if parsed.get("cpu_seconds") is not None and duration and duration > 0:
        return parsed["cpu_seconds"] / duration
    return parsed.get("avg_cpu")


NoData = namedtuple("NoData", "job label")


def _sample(job):
    """Return a sample tuple, or a string naming why the job was skipped."""
    label = next((x for x in job.get("labels", []) if _LABEL_RE.search(x)), None)
    if job.get("conclusion") in (None, "skipped"):
        return "skipped or unfinished job"
    if label is None:
        return "no runs-on class label"
    match = _LABEL_RE.search(label)
    cpu_class, ram_class = int(match.group(1)), int(match.group(2))
    annotations = _annotations(job["id"])
    if annotations is None:
        return "annotation request failed"
    best = None
    missing = False
    for ann in annotations:
        parsed = parse_annotation(ann.get("title"), ann.get("message"), cpu_class, ram_class)
        if ann.get("title") == NOTICE_MISSING_TITLE:
            missing = True
        if parsed and parsed["peak_ram_gib"] is not None:
            # The notice is exact, so it wins over the idle annotation.
            if best is None or ann.get("title") == NOTICE_TITLE:
                best = parsed
    if best is None:
        if missing:
            return "runner has no cgroup data"
        if job.get("conclusion") in FAILED_CONCLUSIONS:
            return NoData(base_name(job["name"]), label)
        return "no resource annotation"
    return (
        base_name(job["name"]),
        label,
        best["peak_ram_gib"],
        _average_cpu(best, job),
        best.get("peak_cpu"),
        best.get("throttled_pct"),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--workflow", default="Canton Build Required")
    parser.add_argument("--branch", default="main")
    parser.add_argument("--limit", type=int, default=15)
    parser.add_argument("--run-ids", help="comma separated run ids, replaces --workflow")
    parser.add_argument(
        "--summary",
        action="store_true",
        help="print a markdown section for a job summary, with the notes under the table",
    )
    args = parser.parse_args(argv)

    run_ids = (
        [int(x) for x in args.run_ids.split(",")]
        if args.run_ids
        else _run_ids(args.workflow, args.branch, args.limit)
    )
    listed = [_jobs(run_id) for run_id in run_ids]
    failed_runs = sum(1 for jobs in listed if jobs is None)
    jobs = [job for found in listed if found for job in found]
    with ThreadPoolExecutor(16) as pool:
        results = list(pool.map(_sample, jobs))
    no_data = [(r.job, r.label) for r in results if isinstance(r, NoData)]
    samples = [r for r in results if not isinstance(r, (str, NoData))]
    skipped = defaultdict(int)
    for r in results:
        if isinstance(r, str):
            skipped[r] += 1
    if failed_runs:
        skipped["job list request failed (whole run)"] = failed_runs
    counts = f"{len(run_ids)} runs, {len(jobs)} jobs, {len(samples)} jobs with data."
    table = format_table(aggregate(samples) + no_data_rows(no_data))
    if args.summary:
        print(
            f"## Runner resource usage\n\n{counts} Skipped: {dict(skipped)}.\n\n{table}\n\n{NOTES}"
        )
        return 0
    print(counts)
    print(f"Skipped: {dict(skipped)}", file=sys.stderr)
    print(NOTES, file=sys.stderr)
    print(table)
    return 0


if __name__ == "__main__":
    sys.exit(main())
