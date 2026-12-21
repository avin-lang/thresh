#!/bin/bash
# Builds the benchmark from an empty cache, makes its data, runs every job as an ordinary program and
# under thresh with one thread and with 1, 2, 4, 8 and 18 workers, and checks that the answers agree.
# Prints one line for each step: what was run, its times in seconds, its peak memory and its answer.
#
#   bench/run.sh [<bytes for each job> [<job>...]]
#
# The size is 1000000000 and the jobs are `words sales join sort` where they are not given. The files
# made are under `.scratch/bench` at the root of the repository; the data is kept for the next run of
# the same size. Exits with 1 if a run fails or an answer differs.
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
bytes=${1:-1000000000}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- words sales join sort
scratch=$root/.scratch/bench
program=$scratch/thresh-bench
data=$scratch/data-$bytes
mkdir -p "$scratch"

avin --version
echo "load: $(sysctl -n vm.loadavg)"

rm -rf "$scratch/cache"
if ! AVIN_CACHE=$scratch/cache avin build "$root/bench" -O2 -o "$program" > "$scratch/build.log" 2>&1; then
  echo "build: failed"
  tail -20 "$scratch/build.log"
  exit 1
fi
rm -rf "$scratch/cache"
echo "build: ok"

if [ ! -f "$data/done" ]; then
  rm -rf "$data"
  mkdir -p "$data"
  "$program" generate "$data" "$bytes" || exit 1
  touch "$data/done"
fi
echo "generate: ok, $(du -sh "$data" | cut -f1)"

failed=0

# measure <name> <command>...: runs the command and prints its line, leaving its answer in `answer`.
measure() {
  local name=$1 out=$scratch/out.txt times=$scratch/time.txt code
  shift
  /usr/bin/time -l "$@" > "$out" 2> "$times"
  code=$?
  answer=$(cat "$out")
  if [ $code -ne 0 ]; then
    echo "$name: failed with $code"
    tail -5 "$times"
    failed=1
    return
  fi
  awk -v name="$name" -v answer="$answer" '
    / real / { real = $1; user = $3; sys = $5 }
    /maximum resident/ { peak = $1 / 1048576 }
    END { printf "%-20s real %7.2f user %7.2f sys %7.2f peak %6.0f MiB  %s\n", name, real, user, sys, peak, answer }
  ' "$times"
}

for job in "$@"; do
  measure "$job plain" "$program" plain "$job" "$data"
  expected=$answer
  for workers in sequential 1 2 4 8 18; do
    measure "$job $workers" env THRESH_WORKERS=$workers "$program" thresh "$job" "$data"
    if [ "$answer" != "$expected" ]; then
      echo "$job $workers: the answer differs from the ordinary program's"
      failed=1
    fi
  done
done
echo "load: $(sysctl -n vm.loadavg)"
exit $failed
