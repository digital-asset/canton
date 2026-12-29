#!/usr/bin/env bash
# Prints the peak memory, average CPU and duration of the runner container as a job annotation.
# Read by scripts/ci/resource_usage_report.py. Never fails the job.
# seconds is the pod lifetime. A runner pod serves one job, so it is close to the job duration.
# The peak is the cgroup high-water mark. It includes page cache, so it is not the process RSS.
# The value is key=value pairs, not JSON, because GitHub masks a lone brace that matches a secret.
# The figures cover this container only, not sidecar containers such as a Postgres container.
# A job killed by the runner or by an out-of-memory kill writes no annotation.
# cpu_seconds is the CPU time used. The report divides it by the job duration from the GitHub API.
# CGROUP_ROOT is only overridden by tests.

set +e
root="${CGROUP_ROOT:-/sys/fs/cgroup}"
read_first() { for f in "$@"; do [ -r "$f" ] && { cat "$f"; return; }; done; }

peak=$(read_first "$root/memory.peak" "$root/memory/memory.max_usage_in_bytes")
limit=$(read_first "$root/memory.max" "$root/memory/memory.limit_in_bytes")
usage_usec=$(awk '$1 == "usage_usec" {print $2}' "$root/cpu.stat" 2>/dev/null)
if [ -z "$usage_usec" ]; then
  nsec=$(read_first "$root/cpuacct/cpuacct.usage" "$root/cpu/cpuacct.usage")
  [ -n "$nsec" ] && usage_usec=$((nsec / 1000))
fi
cpu_max=$(read_first "$root/cpu.max")
# Start of PID 1 in epoch seconds: boot time plus the start offset, in clock ticks since boot.
hz=$(getconf CLK_TCK 2>/dev/null)
start=$(awk -v hz="${hz:-100}" -v btime="$(awk '$1 == "btime" {print $2}' /proc/stat 2>/dev/null)" '
  { sub(/^.*\) /, ""); if (btime != "" && $20 != "") printf "%d", btime + $20 / hz }' /proc/1/stat 2>/dev/null)
now=$(date +%s)

if [ -z "$peak" ] || [ -z "$usage_usec" ] || [ -z "$start" ]; then
  echo "No cgroup resource data on this runner, skipping."
  echo "::notice title=job-resource-summary-missing::no cgroup data"
  exit 0
fi

# cgroup v2 has cpu.stat at the root, v1 has it in the cpu controller directory.
cpu_stat="$root/cpu.stat"
[ -r "$cpu_stat" ] || cpu_stat="$root/cpu/cpu.stat"

# Share of CPU periods in which the cgroup throttled the job. A high value means the class is too small.
throttled_pct=$(awk '$1 == "nr_periods" {p = $2} $1 == "nr_throttled" {t = $2}
  END { if (p > 0) printf "%.1f", 100 * t / p }' "$cpu_stat" 2>/dev/null)

json=$(awk -v peak="$peak" -v limit="$limit" -v usec="$usage_usec" -v cpu_max="$cpu_max" \
  -v throttled="$throttled_pct" -v secs="$((now - start))" 'BEGIN {
    gib = 1024 * 1024 * 1024
    lim_gib = (limit ~ /^[0-9]+$/ && limit < 1e15) ? sprintf("%.1f", limit / gib) : "null"
    split(cpu_max, c, " ")
    lim_cpu = (c[1] ~ /^[0-9]+$/ && c[2] > 0) ? sprintf("%.1f", c[1] / c[2]) : "null"
    avg = secs > 0 ? usec / 1e6 / secs : 0
    cpu_seconds = usec / 1e6
    thr = (throttled ~ /^[0-9.]+$/) ? throttled : "null"
    printf "peak_ram_gib=%.2f ram_limit_gib=%s avg_cpu=%.2f cpu_seconds=%.0f cpu_limit=%s throttled_pct=%s seconds=%d", \
      peak / gib, lim_gib, avg, cpu_seconds, lim_cpu, thr, secs
  }')

echo "::notice title=job-resource-summary::$json"
exit 0
