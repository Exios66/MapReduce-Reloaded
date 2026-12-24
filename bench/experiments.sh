#!/usr/bin/env bash
# The performance evaluation (design.md, "Performance evaluation") on
# the Compose cluster: experiments E0 to E7 (E7 is not part of `all`), each run REPEAT times
# (default 3) on SIZE bytes of input (default 1 GiB) with M (default 32)
# and R (default 4) tasks.
#
# Usage: bench/experiments.sh E0|E1|E2|E3|E4|E5|E6|E7|all
#
# - E0: grep, distsort and Zipf word count on 1, 2 and 4 workers, after
#   E0_WARMUP warm-up runs of each program; with E0_ISOLATE=1 (the default
#   unless DROP_CACHES=1) each run starts with only its own program's input
#   in the page cache.
# - E1: Zipf word count with exponents 0.5, 1.0 and 1.5, with the combiner
#   and without it (-combiner=false).
# - E2: distsort with one worker throttled to 0.2 CPU and with none, each
#   with the coordinator's backup tasks on and off; E2_SETTINGS picks some.
# - E3: distsort with one worker killed at 25%, 50% and 75% of the median
#   time of E3_CALIBRATE undisturbed runs, and with no kill.
# - E4: distsort with the coordinator's write-ahead log, restarted at 50% of
#   the median time of E4_CALIBRATE undisturbed runs, and with no restart.
# - E5: Zipf word count compiled into the workers, against the same program
#   as a job file that the workers interpret: examples/wordcount.go, which
#   calls the compiled helpers api.Words and api.Sum, and
#   bench/jobs/wordcount-naive.go, which does not.
# - E6: word count over real text, with the combiner and without it, as E1
#   does for Zipf words, on three inputs: crawl-eng, the English pages of
#   Common Crawl's text (bench/gen-crawl.py), the real-text result; crawl,
#   its pages in every language, which favors the combiner less; and book,
#   War and Peace's lines repeated (bench/gen-book.py), a fixed-vocabulary
#   best case. It needs scripts/fetch-data.sh warpeace crawl.
# - E7 (#59, not part of `all`): distsort on four workers throttled to
#   different CPU limits, with the coordinator's speculation set to the
#   paper's rule (mixed-paper), LATE (mixed-late) or none (mixed-off);
#   E7_CPUS sets the four limits and E7_SETTINGS picks some settings.
#
# Each experiment writes bench/results/EXPERIMENT/: runs.csv, one row per
# run; machine.json, the commit and the machine; and, for the plots over
# time, tasks-LABEL.csv (scrape-tasks.py) or samples-LABEL.csv
# (scrape-metrics.py) per run; and logs-SETTING-PROGRAM-RUN.log per run, what the
# coordinator and workers logged from before the run's workers restarted
# until it ended, one line per event with its container's name and time. bench/plot-experiments.py draws the plots.
#
# Every run's output is checksummed and compared with the first run on the
# same input, an undisturbed one: E0's warm-up or E3's and E4's calibration
# where there is one. A run that differs has valid=0 and is not plotted.
# The inputs stay in the output volume at /out/exp-input-PROGRAM-SIZE.txt
# (-SIZE-S.txt for word count's Zipf exponent S, -SIZE-TEXT.txt for E6's
# book, crawl and crawl-eng) between
# experiments; make cluster-down keeps them and make cluster-clean removes them.
set -euo pipefail
cd "$(dirname "$0")/.."
# This checkout's output volume, unless make already exported it.
export MR_OUTPUT_VOLUME="${MR_OUTPUT_VOLUME:-$(scripts/output-volume.sh)}"

repeat=${REPEAT:-3}
zipf=1.0      # word count's Zipf exponent; E1 varies it
text=zipf     # word count's input: zipf, book, crawl or crawl-eng; E6 sets the last three
submit_flags=() # extra mr submit flags; E1 sets -combiner=false
jobfile=        # a job file to submit in place of the program; E5 sets it
size=${SIZE:-1073741824}
m=${M:-32}
r=${R:-4}
interval=${INTERVAL:-0.5}
base=(docker compose -p mapreduce -f deploy/compose/compose.yaml)
compose=("${base[@]}")
metrics=http://127.0.0.1:18780/metrics
tmp=$(mktemp -d)
sampler=
ready=
fresh_at= # when fresh last began, for the logs of the run that follows it
results_dir= # the running experiment's directory, set by begin
slow= # the workers E2 and E7 throttle (container IDs), restored however the script exits
cleanup() {
    local c
    [ -z "$sampler" ] || kill "$sampler" 2>/dev/null || true
    for c in $slow; do docker update --cpus 1 "$c" >/dev/null 2>&1 || true; done
    rm -rf "$tmp"
}
trap cleanup EXIT

# Jobs are submitted from the mr container, which sees /out as the cluster
# does (the host client expands inputs on the host's filesystem), and polled
# with a host client, which is faster than a container per call.
(cd go && go build -o "$tmp/mr" ./cmd/mr)
mr=$tmp/mr

in_volume() { docker run --rm -v "$MR_OUTPUT_VOLUME":/out golang:1.26-alpine "$@"; }
log() { echo "[$(date +%T)] $*" >&2; }

# save_logs FILE SINCE: saves what the cluster's containers logged since
# SINCE (an RFC 3339 time) to FILE, each line stamped and named for its
# container. A run's logs are all that explains a failed, slow or invalid
# run once the next run recreates the containers. A failure to save is
# reported and does not stop the experiment.
save_logs() {
    "${compose[@]}" logs --no-color --timestamps --since "$2" > "$1" 2>&1 ||
        echo "experiments: could not save the cluster's logs to $1" >&2
}

# configure WORKERS [OVERRIDE.yaml]: restarts the cluster with WORKERS
# workers and a new coordinator, which reopens its log (E4 deletes the old
# one first), and waits until that many workers are registered and no lost
# one is still counted.
configure() {
    compose=("${base[@]}")
    [ -z "${2:-}" ] || compose+=(-f "deploy/compose/$2")
    "${compose[@]}" up -d --build --force-recreate --remove-orphans --scale worker="$1" coordinator worker >/dev/null 2>&1
    # A recreated coordinator tells its workers to exit; start them again.
    "${compose[@]}" up -d --scale worker="$1" coordinator worker >/dev/null 2>&1
    wait_workers "$1"
}

wait_workers() {
    local n
    for _ in $(seq 120); do
        # An unreachable coordinator is the likeliest failure: it must count as
        # no workers and be retried, not stop the script under `set -e`.
        n=$(curl -fsS "$metrics" 2>/dev/null | awk '$1 == "mr_workers" { print $2 }') || n=
        [ "$n" = "$1" ] && return 0
        sleep 0.5
    done
    echo "experiments: expected $1 workers, the coordinator has ${n:-none}" >&2
    # Without these logs nothing explains the failed registration once the
    # next start recreates the containers.
    [ -z "$results_dir" ] ||
        save_logs "$results_dir/logs-registration-timeout.log" "${fresh_at:-1970-01-01T00:00:00Z}"
    exit 1
}

# cache_prepare DIR EXPERIMENT SETTING PROGRAM RUN: before submission,
# appends a "start" snapshot to DIR/cache.jsonl; cache_finish records the
# corresponding "end" snapshot. disk_read_sectors is a host-wide counter
# including reads by other processes; it cannot determine whether this trial's
# input was cached. Without DROP_CACHES=1, the input may remain cached. With
# it, pending writes are synced and the kernel's page, dentry and inode caches
# are dropped across the whole machine. This needs root or passwordless sudo
# and a writable /proc/sys; failure to drop exits before recording the start
# row. Every trial of one comparison must
# share a cache state; docs/runbook.md says so.
cache_prepare() {
    local dropped=false
    mkdir -p "$1"
    if [ "${DROP_CACHES:-}" = 1 ]; then
        sync
        if [ "$(id -u)" = 0 ]; then
            echo 3 > /proc/sys/vm/drop_caches || dropped=failed
        else
            echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null || dropped=failed
        fi
        if [ "$dropped" = failed ]; then
            echo "experiments: DROP_CACHES=1, but the page cache could not be dropped (needs root or passwordless sudo, and a writable /proc/sys)" >&2
            exit 1
        fi
        dropped=true
    fi
    cache_row "$1" start "$2" "$3" "$4" "$5" "$dropped"
}

# cache_finish DIR EXPERIMENT SETTING PROGRAM RUN: appends an "end" snapshot
# to DIR/cache.jsonl with dropped set to null.
cache_finish() {
    cache_row "$1" end "$2" "$3" "$4" "$5" null
}

# cache_row DIR PHASE EXPERIMENT SETTING PROGRAM RUN DROPPED: appends a JSON
# snapshot to DIR/cache.jsonl. DROPPED is the JSON literal true, false or
# null; input_bytes comes from SIZE. Memory values are in KiB. An unavailable
# metric is null when no value is read; missing memory fields in readable data
# are zero. disk_read_sectors is a cumulative count for whole sd, vd, xvd,
# nvme and mmcblk disks, excluding partitions and other device names. It is
# null when no disk is recognized. An append error is returned to the caller.
cache_row() {
    local mem_free cached dirty ram sectors
    read -r mem_free cached dirty ram < <(awk '$1 == "MemFree:" { f = $2 } $1 == "Cached:" { c = $2 } $1 == "Dirty:" { d = $2 } $1 == "MemTotal:" { t = $2 } END { print f + 0, c + 0, d + 0, t + 0 }' /proc/meminfo 2>/dev/null) || true
    sectors=$(awk '$3 ~ /^(sd[a-z]+|vd[a-z]+|xvd[a-z]+|nvme[0-9]+n[0-9]+|mmcblk[0-9]+)$/ { s += $6; found = 1 } END { if (found) print s + 0 }' /proc/diskstats 2>/dev/null) || sectors=
    printf '{"phase":"%s","experiment":"%s","setting":"%s","program":"%s","run":%s,"at":"%s","dropped":%s,"input_bytes":%s,"mem_free_kib":%s,"cached_kib":%s,"dirty_kib":%s,"ram_kib":%s,"disk_read_sectors":%s}\n' \
        "$2" "$3" "$4" "$5" "$6" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$7" "$size" \
        "${mem_free:-null}" "${cached:-null}" "${dirty:-null}" "${ram:-null}" "${sectors:-null}" >> "$1/cache.jsonl"
}

# input PROGRAM: generates PROGRAM's input once and prints its path.
# Cached paths include size in bytes and, for word count, the current zipf
# exponent used to generate the input.
input() {
    # The size is in the name, so a run with another SIZE makes its own input.
    local path=/out/exp-input-$1-$size.txt gen
    case $1 in
    grep) gen=(bench/gen-grep.py "$size" 42) ;;
    distsort) gen=(bench/gen-sort.py "$size" 42) ;;
    wordcount)
        path=/out/exp-input-$1-$size-$text.txt
        case $text in
        zipf)
            gen=(bench/gen-zipf.py "$size" 42 "$zipf")
            path=/out/exp-input-$1-$size-$zipf.txt
            ;;
        book) gen=(bench/gen-book.py "$size" 42) ;;
        crawl) gen=(bench/gen-crawl.py "$size" all) ;;
        crawl-eng) gen=(bench/gen-crawl.py "$size" eng) ;;
        esac
        ;;
    esac
    if ! in_volume test -f "$path"; then
        log "generating $size bytes for $1"
        python3 "${gen[@]}" > "$tmp/input.txt"
        "${compose[@]}" cp "$tmp/input.txt" "coordinator:$path" >/dev/null 2>&1
        rm "$tmp/input.txt"
    fi
    echo "$path"
}

params() { if [ "$1" = grep ]; then echo "-param pattern=XYZ"; fi; }

checksum() { in_volume sh -c "cat $1/part-r-* | sha256sum | cut -d' ' -f1"; }

# valid INPUT OUTPUT: prints 1 if OUTPUT matches the reference checksum for
# INPUT's basename, or 0 otherwise. The first call for that basename saves
# OUTPUT's checksum as the reference in $tmp.
valid() {
    local sum ref=$tmp/ref-${1##*/}
    sum=$(checksum "$2")
    [ -f "$ref" ] || echo "$sum" > "$ref"
    [ "$sum" = "$(cat "$ref")" ] && echo 1 || echo 0
}

counter() { awk -v name="$1" '$1 == name { print $2 }' "$tmp/status"; }

# fresh WORKERS: restarts workers to clear their temporary map output and
# waits for WORKERS registrations before sampling. Records the restart time
# for the next run's logs and marks the workers ready. Exits if restarting or
# registration fails, or if / has less than 5 GiB free or cannot be checked.
fresh() {
    fresh_at=$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)
    if ! "${compose[@]}" restart worker >/dev/null; then
        echo "experiments: worker restart failed; stopping" >&2
        exit 1
    fi
    wait_workers "$1"
    local free
    free=$(df -Pk / | awk 'NR == 2 { print $4 }') || free=
    if [[ ! "$free" =~ ^[0-9]+$ ]]; then
        echo "experiments: cannot determine free space on /; stopping" >&2
        exit 1
    fi
    if ! [ "$free" -ge $((5 << 20)) ]; then
        echo "experiments: under 5 GB free on /; stopping" >&2
        exit 1
    fi
    ready=1
}

# start_sampler tasks|bytes FILE: prepares four workers unless already ready,
# then samples coordinator tasks or worker byte counters into FILE in the
# background. Saves the process ID in sampler for stop_sampler and cleanup.
start_sampler() { # tasks|bytes FILE; the experiments that sample use 4 workers
    [ -n "$ready" ] || fresh 4
    if [ "$1" = tasks ]; then
        python3 bench/scrape-tasks.py "$interval" 86400 "$metrics" > "$2" &
    else
        local urls=() id ip
        for id in $("${compose[@]}" ps -q worker); do
            ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id")
            urls+=("http://$ip:8081/metrics")
        done
        python3 bench/scrape-metrics.py "$interval" 86400 "${urls[@]}" > "$2" &
    fi
    sampler=$!
}

stop_sampler() {
    [ -n "$sampler" ] || return 0
    sleep "$(awk -v i="$interval" 'BEGIN { print 2 * i }')"
    kill "$sampler"
    wait "$sampler" 2>/dev/null || true
    sampler=
}

# run EXPERIMENT SETTING PROGRAM RUN WORKERS EVENT_AT [EVENT]: runs one job
# and appends its row to runs.csv. EVENT is a command run in the background
# EVENT_AT seconds after the job is submitted. The job is polled with
# mr status, which, unlike submit -wait, lets this script give up on it.
# The job uses the current submit_flags; its output directory is removed
# before submission and after a completed run. Attempts to save cluster logs
# from before the workers restarted to logs-SETTING-PROGRAM-RUN.log in the
# experiment's directory. Records a cache start snapshot before submission
# and an end snapshot after polling finishes, including on failure or timeout.
# If cache dropping fails, exits before submission. If submission fails,
# reports its error, attempts to save the logs and exits without an end row.
run() {
    local exp=$1 setting=$2 program=$3 n=$4 workers=$5 at=$6 event=${7:-}
    local dir=bench/results/$exp out=/out/exp-$1-$2-$4 in start end state job since
    # Before the workers restart, so the log holds their registrations too:
    # a sampled run's workers restarted in start_sampler, before run.
    since=$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)
    [ -z "$ready" ] || since=${fresh_at:-$since}
    in=$(input "$program")
    in_volume rm -rf "$out"
    [ -n "$ready" ] || fresh "$workers"
    ready=
    log "$exp $setting $program run $n"
    cache_prepare "$dir" "$exp" "$setting" "$program" "$n"
    # Timed from submission, after the mr container has started.
    # shellcheck disable=SC2046
    # A job file is read from the repository's examples/ or bench/jobs/,
    # mounted read-only.
    job=$("${compose[@]}" run --rm -q -v "$PWD/examples:/examples:ro" -v "$PWD/bench/jobs:/jobs:ro" mr submit -coordinator coordinator:7070 -m "$m" -r "$r" \
        $(params "$program") ${submit_flags[@]+"${submit_flags[@]}"} "${jobfile:-$program}" "$out" "$in" 2>"$tmp/submit.err" | tail -1) || job= # not to stop silently under set -e
    if [ -z "$job" ]; then
        echo "experiments: mr submit failed for $exp $setting run $n" >&2
        cat "$tmp/submit.err" >&2
        save_logs "$dir/logs-$setting-$program-$n.log" "$since"
        exit 1
    fi
    start=$(date +%s.%N)
    local pid=
    if [ -n "$event" ]; then
        (sleep "$at" && eval "$event" >/dev/null 2>&1) &
        pid=$!
    fi
    state=
    local deadline=$((SECONDS + 900))
    while [ "$state" != SUCCEEDED ] && [ "$state" != FAILED ] && [ "$state" != CANCELLED ]; do
        if [ "$SECONDS" -ge "$deadline" ]; then
            state=TIMEOUT
            echo "x TIMEOUT" > "$tmp/status"
            break
        fi
        sleep 0.25
        "$mr" status "$job" > "$tmp/status" 2>/dev/null || continue
        state=$(awk 'NR == 1 { print $2 }' "$tmp/status")
    done
    end=$(date +%s.%N)
    cache_finish "$dir" "$exp" "$setting" "$program" "$n"
    # An event still pending missed the job: cancel it, and do not count the run.
    local missed=0
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        missed=1
        log "$exp $setting run $n finished before its event at ${at}s; marked invalid"
    fi
    [ -z "$pid" ] || wait "$pid" 2>/dev/null || true
    save_logs "$dir/logs-$setting-$program-$n.log" "$since"
    echo "$exp,$setting,$program,$workers,$n,$size,$m,$r,$at,$state,$(counter seconds)," \
        "$(awk -v s="$start" -v e="$end" 'BEGIN { printf "%.3f", e - s }'),$(counter backups),$(counter backups_won)," \
        "$(counter map.output.bytes),$(if [ "$state" = SUCCEEDED ] && [ "$missed" = 0 ]; then valid "$in" "$out"; else echo 0; fi),$job" |
        tr -d ' ' >> "$dir/runs.csv"
    in_volume rm -rf "$out"
}

# prune_volume EXPERIMENT: deletes what earlier runs left in the output
# volume that no run of this size reads: this experiment's outputs from
# interrupted runs, and inputs of other sizes or older names. Inputs of
# this size stay cached.
prune_volume() {
    # shellcheck disable=SC2016 # expanded by the container's shell
    in_volume sh -c 'cd /out && for f in exp-input-*; do
        case $f in
        exp-input-grep-"$1".txt | exp-input-distsort-"$1".txt | exp-input-wordcount-"$1"-*.txt) ;;
        *) rm -f -- "$f" ;;
        esac
    done
    rm -rf -- exp-"$2"-*' sh "$size" "$1"
}

# begin EXPERIMENT: starts the experiment's results. Results of an earlier
# run move to bench/results/previous/, which keeps the last three per
# experiment and reports each older result before deleting it; results worth
# keeping go in bench/evaluation/ (bench/README.md).
begin() { # EXPERIMENT
    local dir=bench/results/$1 old=()
    if [ -f "$dir/runs.csv" ]; then
        mkdir -p bench/results/previous
        mv "$dir" "bench/results/previous/$1-$(date +%Y%m%d-%H%M%S)"
        old=("bench/results/previous/$1-"*) # oldest first: the names sort by time
        while [ "${#old[@]}" -gt 3 ]; do
            echo "experiments: deleting ${old[0]}: only the last three runs of $1 are kept; results worth keeping go in bench/evaluation/" >&2
            rm -rf "${old[0]}"
            old=("${old[@]:1}")
        done
    fi
    prune_volume "$1"
    mkdir -p "$dir"
    results_dir=$dir
    echo "experiment,setting,program,workers,run,input_bytes,m,r,event_at,state,seconds,wall_seconds,backups,backups_won,map_output_bytes,valid,job" > "$dir/runs.csv"
    python3 - "$(git rev-parse HEAD)" "$(git status --porcelain | wc -l)" "$(docker version --format '{{.Server.Version}}')" > "$dir/machine.json" <<'EOF'
import json, os, platform, sys
cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "")
mem = next(int(l.split()[1]) * 1024 for l in open("/proc/meminfo") if l.startswith("MemTotal:"))
json.dump({"commit": sys.argv[1], "dirty": int(sys.argv[2]) > 0, "cpus": os.cpu_count(), "cpu": cpu,
           "memory_bytes": mem, "kernel": platform.release(), "docker": sys.argv[3]}, sys.stdout, indent=2)
print()
EOF
}

# The median wall time of an experiment's normal runs.
median() { awk -F, -v s="$2" '$2 == s && $16 == 1 { print $12 }' "bench/results/$1/runs.csv" | sort -n | awk '{ a[NR] = $1 } END { print a[int((NR + 1) / 2)] }'; }

# need_count NAME VALUE MIN: stops the script before the cluster starts
# unless VALUE is a whole number of at least MIN.
need_count() {
    if ! [[ $2 =~ ^[0-9]+$ ]] || [ "$2" -lt "$3" ]; then
        echo "$1: '$2' is not a whole number of at least $3" >&2
        exit 2
    fi
}

# E0 first runs each program E0_WARMUP times (default 1) on four workers as
# its own setting, warmup, which the plots leave out, so no measured run is
# the first to read its input. Then every program on every number of workers
# takes its turn within each repeat, in reverse order on even repeats, so
# drift in the machine falls on no one setting (#282).
#
# E0 is the one experiment with three 1 GiB inputs, and the two not running
# stay in the page cache. In the reruns at 8f0ddb9 E0's distsort read
# 1.1-1.7 GiB from disk per run, against about 0.1 GiB for the same job in
# E2, E3 and E4, which keep one input (#347). So with E0_ISOLATE=1 (the
# default) every E0 run, warm-up or measured, starts with the other two
# inputs dropped from the page cache and its own read in. E0_ISOLATE=0 gives
# the order those reruns used. DROP_CACHES=1 makes every run cold, so it
# turns isolation off by default; asking for both is an error.
e0_warmup=${E0_WARMUP:-1}
if [ "${DROP_CACHES:-}" = 1 ]; then
    e0_isolate=${E0_ISOLATE-0}
else
    e0_isolate=${E0_ISOLATE-1}
fi

# drop_cache PATH...: drops the volume's files at PATH from the page cache.
# The files are root's, so bench/drop-cache.py runs in a container.
drop_cache() {
    docker run --rm -v "$MR_OUTPUT_VOLUME":/out -v "$PWD/bench:/bench:ro" \
        python:3.13-alpine python /bench/drop-cache.py "$@"
}

# isolate PROGRAM: generates any missing E0 input, drops every other input
# in the volume from the page cache, then reads PROGRAM's input in. The
# others are the two other E0 inputs and any word count inputs E1 and E6
# left, which prune_volume keeps.
isolate() {
    local p path own others=()
    for p in grep distsort wordcount; do
        path=$(input "$p")
        if [ "$p" = "$1" ]; then own=$path; fi
    done
    # shellcheck disable=SC2016 # expanded by the container's shell
    while IFS= read -r path; do
        if [ "$path" != "$own" ]; then others+=("$path"); fi
    done < <(in_volume sh -c 'for f in /out/exp-input-*; do
        if [ -f "$f" ]; then echo "$f"; fi
    done')
    log "E0 isolates $1's input"
    if ! drop_cache "${others[@]}"; then
        echo "experiments: could not drop the page cache; stopping" >&2
        exit 1
    fi
    in_volume sh -c "cat '$own' > /dev/null"
}

e0() {
    local n cells cell order program workers
    need_count E0_WARMUP "$e0_warmup" 0
    if [ "$e0_isolate" != 0 ] && [ "$e0_isolate" != 1 ]; then
        echo "E0_ISOLATE: '$e0_isolate' is not 0 or 1" >&2
        exit 2
    fi
    # DROP_CACHES=1 empties the page cache before every run, which would
    # undo the input isolate just read in.
    if [ "$e0_isolate" = 1 ] && [ "${DROP_CACHES:-}" = 1 ]; then
        echo "E0: E0_ISOLATE=1 and DROP_CACHES=1 conflict; set E0_ISOLATE=0 for cold runs" >&2
        exit 2
    fi
    begin E0
    configure 4
    for program in grep distsort wordcount; do
        for n in $(seq "$e0_warmup"); do
            [ "$e0_isolate" = 0 ] || isolate "$program"
            run E0 warmup "$program" "$n" 4 ""
        done
    done
    cells=
    for program in grep distsort wordcount; do
        for workers in 4 2 1; do cells="$cells $program:$workers"; done
    done
    for n in $(seq "$repeat"); do
        order=$cells
        if [ $((n % 2)) = 0 ]; then
            order=
            for cell in $cells; do order="$cell $order"; done
        fi
        for cell in $order; do
            program=${cell%:*} workers=${cell#*:}
            configure "$workers"
            [ "$e0_isolate" = 0 ] || isolate "$program"
            run E0 "w$workers" "$program" "$n" "$workers" ""
        done
    done
    configure 4
}

# E1 compares word count with the combiner on and off on four workers at
# Zipf exponents 0.5, 1.0 and 1.5. It pairs settings within each run and swaps
# which goes first on even runs to balance page cache effects.
e1() {
    begin E1
    configure 4
    local n combiner order
    for zipf in 0.5 1.0 1.5; do
        for n in $(seq "$repeat"); do
            order="on off"
            [ $((n % 2)) = 1 ] || order="off on"
            for combiner in $order; do
                submit_flags=()
                [ "$combiner" = on ] || submit_flags=(-combiner=false)
                run E1 "s$zipf-$combiner" wordcount "$n" 4 ""
            done
        done
    done
    zipf=1.0 submit_flags=()
}

# need_e6: E6 needs its two inputs. `all` checks them first, so a missing
# download does not surface after E0 to E5 have run.
need_e6() {
    if [ ! -f data/input/warpeace/warpeace.txt ] || ! ls data/input/crawl/*.warc.wet.gz >/dev/null 2>&1; then
        echo "experiments: E6 needs War and Peace and Common Crawl's text; run scripts/fetch-data.sh warpeace and scripts/fetch-data.sh crawl" >&2
        exit 1
    fi
}

# E6 is E1 on real text: word count over crawled English pages, crawled
# pages in every language and War and Peace's lines repeated, with the
# combiner on and off, in the same alternating order.
e6() {
    need_e6
    begin E6
    configure 4
    local n combiner order
    for text in crawl-eng crawl book; do
        for n in $(seq "$repeat"); do
            order="on off"
            [ $((n % 2)) = 1 ] || order="off on"
            for combiner in $order; do
                submit_flags=()
                [ "$combiner" = on ] || submit_flags=(-combiner=false)
                run E6 "$text-$combiner" wordcount "$n" 4 ""
            done
        done
    done
    text=zipf submit_flags=()
}

# E2_SETTINGS limits E2 to some of its settings. The settings take turns
# within each repeat, in reverse order on even repeats, so drift in the
# machine over the experiment does not fall on one setting.
e2_settings=${E2_SETTINGS:-normal normal-no-backups straggler-backups straggler-no-backups}

e2() {
    local order s
    # A misspelled setting would run as backups-on and be left out of the
    # plot, so reject it before the cluster starts.
    for s in $e2_settings; do
        case $s in
        normal | normal-no-backups | straggler-backups | straggler-no-backups) ;;
        *)
            echo "E2_SETTINGS: unknown setting '$s'; expected normal, normal-no-backups, straggler-backups or straggler-no-backups" >&2
            exit 2
            ;;
        esac
    done
    begin E2
    for n in $(seq "$repeat"); do
        order=$e2_settings
        if [ $((n % 2)) = 0 ]; then
            order=
            for s in $e2_settings; do order="$s $order"; done
        fi
        for setting in $order; do
            case $setting in
            *-no-backups) configure 4 backups-off.yaml ;;
            *) configure 4 ;;
            esac
            slow=
            case $setting in normal*) ;; *) slow=$("${compose[@]}" ps -q worker | head -1) ;; esac
            [ -z "$slow" ] || docker update --cpus 0.2 "$slow" >/dev/null
            start_sampler tasks "bench/results/E2/tasks-$setting-$n.csv"
            run E2 "$setting" distsort "$n" 4 ""
            stop_sampler
            [ -z "$slow" ] || docker update --cpus 1 "$slow" >/dev/null
            slow=
        done
    done
    configure 4
}

# E7 is #59: the paper's backup rule, LATE and no backups, on workers of
# different speeds. The four workers get the CPU limits in E7_CPUS (the
# first worker gets the first), where E2 slows one. E7_SETTINGS limits it to
# some settings, which take turns as in E2. It is not part of `all`, and
# bench/plot-experiments.py does not draw it: runs.csv has the job times and
# the backup counts.
e7_settings=${E7_SETTINGS:-mixed-paper mixed-late mixed-off}
e7_cpus=${E7_CPUS:-1 0.6 0.3 0.15}

# throttle CPUS...: limits the running workers to CPUS, one value each, in
# the order compose lists them. It saves their IDs in slow, so that cleanup
# and unthrottle restore them.
throttle() {
    local ids=() id i cpus=("$@")
    # A read loop rather than mapfile, which macOS's bash 3.2 lacks (#373).
    while IFS= read -r id || [ -n "$id" ]; do ids+=("$id"); done < <("${compose[@]}" ps -q worker)
    if [ "${#ids[@]}" != "$#" ]; then
        echo "experiments: ${#ids[@]} workers are running; expected $# CPU limits" >&2
        exit 1
    fi
    slow=${ids[*]}
    for i in "${!ids[@]}"; do
        docker update --cpus "${cpus[$i]}" "${ids[$i]}" >/dev/null
    done
}

unthrottle() {
    local c
    for c in $slow; do docker update --cpus 1 "$c" >/dev/null; done
    slow=
}

e7() {
    local order s v n
    # A misspelled setting would run as the paper's rule and be left out of
    # the comparison, so reject it before the cluster starts.
    for s in $e7_settings; do
        case $s in
        mixed-paper | mixed-late | mixed-off) ;;
        *)
            echo "E7_SETTINGS: unknown setting '$s'; expected mixed-paper, mixed-late or mixed-off" >&2
            exit 2
            ;;
        esac
    done
    # shellcheck disable=SC2086 # E7_CPUS is a list
    set -- $e7_cpus
    if [ $# != 4 ]; then
        echo "E7_CPUS: '$e7_cpus' has $# limits; expected 4, one for each worker" >&2
        exit 2
    fi
    for v in "$@"; do
        if ! [[ $v =~ ^([0-9]+\.?[0-9]*|\.[0-9]+)$ ]] || ! awk -v v="$v" 'BEGIN { exit !(v > 0) }'; then
            echo "E7_CPUS: '$v' is not a positive number of CPUs" >&2
            exit 2
        fi
    done
    begin E7
    echo "$e7_cpus" > "$results_dir/cpus.txt"
    for n in $(seq "$repeat"); do
        order=$e7_settings
        if [ $((n % 2)) = 0 ]; then
            order=
            for s in $e7_settings; do order="$s $order"; done
        fi
        for setting in $order; do
            case $setting in
            mixed-off) configure 4 backups-off.yaml ;;
            mixed-late) configure 4 speculation-late.yaml ;;
            *) configure 4 ;;
            esac
            throttle "$@"
            start_sampler tasks "bench/results/E7/tasks-$setting-$n.csv"
            run E7 "$setting" distsort "$n" 4 ""
            stop_sampler
            unthrottle
        done
    done
    configure 4
}

# E3 kills a worker at 25%, 50% and 75% of an undisturbed run's time. The
# kill times come from E3_CALIBRATE runs of their own setting, calibrate,
# which the plots leave out; then normal and the three kill settings take
# turns within each repeat, in reverse order on even repeats, as in E2, so
# drift in the machine does not fall on one setting (#282).
e3_calibrate=${E3_CALIBRATE:-3}
e3_settings="normal kill-25 kill-50 kill-75"

e3() {
    local n t order s at pct victim
    need_count E3_CALIBRATE "$e3_calibrate" 1
    begin E3
    configure 4
    for n in $(seq "$e3_calibrate"); do run E3 calibrate distsort "$n" 4 ""; done
    t=$(median E3 calibrate)
    if [ -z "$t" ]; then
        echo "experiments: E3 has no valid calibrate run to time its disturbances from; stopping" >&2
        exit 1
    fi
    for n in $(seq "$repeat"); do
        order=$e3_settings
        if [ $((n % 2)) = 0 ]; then
            order=
            for s in $e3_settings; do order="$s $order"; done
        fi
        for setting in $order; do
            start_sampler bytes "bench/results/E3/samples-$setting-$n.csv"
            if [ "$setting" = normal ]; then
                run E3 normal distsort "$n" 4 ""
                stop_sampler
                continue
            fi
            pct=${setting#kill-}
            at=$(awk -v t="$t" -v p="$pct" 'BEGIN { printf "%.1f", t * p / 100 }')
            victim=$("${compose[@]}" ps -q worker | tail -1)
            run E3 "$setting" distsort "$n" 4 "$at" "docker kill $victim"
            stop_sampler
            "${compose[@]}" up -d --scale worker=4 worker >/dev/null 2>&1
            wait_workers 4
        done
    done
}

# E4 restarts the coordinator at half an undisturbed run's time, taken from
# E4_CALIBRATE runs of their own setting, calibrate, which the plots leave
# out. Then normal and restart take turns within each repeat, in reverse
# order on even repeats, as in E3 (#282). Every run starts with a fresh log,
# so each restart replays its own job only, however many ran before it.
e4_calibrate=${E4_CALIBRATE:-3}
e4_settings="normal restart"

e4() {
    local n t at order s coordinator
    need_count E4_CALIBRATE "$e4_calibrate" 1
    begin E4
    for n in $(seq "$e4_calibrate"); do
        fresh_log
        run E4 calibrate distsort "$n" 4 ""
    done
    t=$(median E4 calibrate)
    if [ -z "$t" ]; then
        echo "experiments: E4 has no valid calibrate run to time its disturbances from; stopping" >&2
        exit 1
    fi
    at=$(awk -v t="$t" 'BEGIN { printf "%.1f", t / 2 }')
    for n in $(seq "$repeat"); do
        order=$e4_settings
        if [ $((n % 2)) = 0 ]; then
            order=
            for s in $e4_settings; do order="$s $order"; done
        fi
        for setting in $order; do
            fresh_log
            start_sampler tasks "bench/results/E4/tasks-$setting-$n.csv"
            if [ "$setting" = normal ]; then
                run E4 normal distsort "$n" 4 ""
                stop_sampler
                continue
            fi
            coordinator=$("${compose[@]}" ps -q coordinator)
            # SIGKILL, so the coordinator crashes instead of telling its workers to exit.
            run E4 restart distsort "$n" 4 "$at" "docker kill $coordinator && docker start $coordinator"
            stop_sampler
            wait_workers 4
        done
    done
    fresh_log
}

# fresh_log: stops the coordinator, so that nothing is appended to its log
# after it is deleted, deletes the log and starts four workers.
fresh_log() {
    "${base[@]}" stop coordinator >/dev/null 2>&1
    in_volume rm -rf /out/wal
    configure 4
}

# E5 runs Zipf word count as the compiled-in program and as two job files,
# which every worker interprets (ADR 0015), on the same input; the outputs
# must match. "interpreted" is examples/wordcount.go, "naive" is
# bench/jobs/wordcount-naive.go. It rotates which runs first and samples the
# coordinator's task counts for the map phase's end.
e5() {
    begin E5
    configure 4
    local n kind order
    for n in $(seq "$repeat"); do
        case $((n % 3)) in
        1) order="compiled interpreted naive" ;;
        2) order="interpreted naive compiled" ;;
        *) order="naive compiled interpreted" ;;
        esac
        for kind in $order; do
            case $kind in
            compiled) jobfile= ;;
            interpreted) jobfile=/examples/wordcount.go ;;
            naive) jobfile=/jobs/wordcount-naive.go ;;
            esac
            start_sampler tasks "bench/results/E5/tasks-$kind-$n.csv"
            run E5 "$kind" wordcount "$n" 4 ""
            stop_sampler
        done
    done
    jobfile=
}

case ${1:-} in
E0) e0 ;;
E1) e1 ;;
E2) e2 ;;
E3) e3 ;;
E4) e4 ;;
E5) e5 ;;
E6) e6 ;;
E7) e7 ;;
all)
    need_e6 # before E0, not after E5
    # Not an && list: set -e does not apply to a function called there.
    e0
    e1
    e2
    e3
    e4
    e5
    e6
    ;;
*)
    echo "usage: bench/experiments.sh E0|E1|E2|E3|E4|E5|E6|E7|all" >&2
    exit 2
    ;;
esac
log "done"
