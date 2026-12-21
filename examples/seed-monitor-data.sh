#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DB_PATH="${DAGFLOW_DB_PATH:-${REPO_ROOT}/backend/dagflow.db}"
MINUTES="${1:-90}"

python3 - "${DB_PATH}" "${MINUTES}" <<'PY'
import json
import math
import random
import sqlite3
import sys
import time

db_path = sys.argv[1]
minutes = int(sys.argv[2])

QUEUE_BOUNDS = [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600]
EXEC_BOUNDS = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600, 1800, 3600]

def make_buckets(bounds, samples):
    counts = [0] * (len(bounds) + 1)
    for v in samples:
        val = max(0.0, v)
        placed = False
        for i, b in enumerate(bounds):
            if val <= b:
                counts[i] += 1
                placed = True
                break
        if not placed:
            counts[-1] += 1
    return json.dumps(counts)

def sample_lognormal(n, median, sigma):
    return [random.lognormvariate(math.log(max(median, 0.005)), sigma) for _ in range(n)]

conn = sqlite3.connect(db_path)
cur = conn.cursor()

# Ensure tables exist (matches backend/internal/monitor/builtin_model.go)
cur.executescript("""
CREATE TABLE IF NOT EXISTS monitor_task_bucket (
    bucket_ts INTEGER NOT NULL,
    instance_id VARCHAR(64) NOT NULL,
    task_name VARCHAR(128) NOT NULL,
    succeeded_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    cancelled_count INTEGER NOT NULL DEFAULT 0,
    running_max REAL NOT NULL DEFAULT 0,
    pending_overdue_max REAL NOT NULL DEFAULT 0,
    pending_scheduled_max REAL NOT NULL DEFAULT 0,
    queue_buckets TEXT,
    exec_buckets TEXT,
    PRIMARY KEY (bucket_ts, instance_id, task_name)
);
CREATE INDEX IF NOT EXISTS idx_mtb_task_ts ON monitor_task_bucket (task_name, bucket_ts);

CREATE TABLE IF NOT EXISTS monitor_subtask_bucket (
    bucket_ts INTEGER NOT NULL,
    instance_id VARCHAR(64) NOT NULL,
    task_name VARCHAR(128) NOT NULL,
    subtask_name VARCHAR(128) NOT NULL,
    protocol VARCHAR(32) NOT NULL,
    running_max REAL NOT NULL DEFAULT 0,
    waiting_max REAL NOT NULL DEFAULT 0,
    busy_requeue_count INTEGER NOT NULL DEFAULT 0,
    receiver_depth_max REAL NOT NULL DEFAULT 0,
    queue_buckets TEXT,
    exec_buckets TEXT,
    PRIMARY KEY (bucket_ts, instance_id, task_name, subtask_name, protocol)
);
CREATE INDEX IF NOT EXISTS idx_msb_task_sub_ts ON monitor_subtask_bucket (task_name, subtask_name, bucket_ts);

CREATE TABLE IF NOT EXISTS monitor_worker_bucket (
    bucket_ts INTEGER NOT NULL,
    instance_id VARCHAR(64) NOT NULL,
    node_id VARCHAR(128) NOT NULL,
    func_name VARCHAR(128) NOT NULL,
    call_ok_count INTEGER NOT NULL DEFAULT 0,
    call_busy_count INTEGER NOT NULL DEFAULT 0,
    call_error_count INTEGER NOT NULL DEFAULT 0,
    failover_busy_retry INTEGER NOT NULL DEFAULT 0,
    failover_ok INTEGER NOT NULL DEFAULT 0,
    failover_exhausted INTEGER NOT NULL DEFAULT 0,
    active_max REAL NOT NULL DEFAULT 0,
    max_conc REAL NOT NULL DEFAULT 0,
    call_buckets TEXT,
    PRIMARY KEY (bucket_ts, instance_id, node_id, func_name)
);
CREATE INDEX IF NOT EXISTS idx_mwb_func_ts ON monitor_worker_bucket (func_name, bucket_ts);
CREATE INDEX IF NOT EXISTS idx_mwb_node_ts ON monitor_worker_bucket (node_id, bucket_ts);
""")

# Clear previous demo rows
cur.execute("DELETE FROM monitor_task_bucket WHERE instance_id = 'demo-seed'")
cur.execute("DELETE FROM monitor_subtask_bucket WHERE instance_id = 'demo-seed'")
cur.execute("DELETE FROM monitor_worker_bucket WHERE instance_id = 'demo-seed'")

random.seed(42)
now_min = (int(time.time()) // 60) * 60
start_min = now_min - (minutes - 1) * 60

flows = [
    ("aigc-video-pipeline", 18, 0.35, 14.0, 0.03),
    ("image-batch-enhance", 42, 0.12, 2.8, 0.015),
    ("audio-tts-synthesis", 28, 0.22, 6.5, 0.02),
]

subtasks = [
    ("aigc-video-pipeline", "validate_script", "remoteFunc", 0.06, 0.45, False),
    ("aigc-video-pipeline", "render_video", "remoteFunc", 0.65, 12.5, True),
    ("aigc-video-pipeline", "tts_subtitle", "http", 0.18, 5.2, True),
    ("aigc-video-pipeline", "merge_and_qc", "remoteFunc", 0.15, 2.4, False),
    ("image-batch-enhance", "upscale_4k", "remoteFunc", 0.25, 2.6, False),
    ("audio-tts-synthesis", "synthesize_voice", "http", 0.14, 4.8, True),
]

workers = [
    ("worker-render-1", "render_video", 8, 12.0),
    ("worker-render-2", "render_video", 8, 10.5),
    ("worker-media-1", "validate_script", 16, 0.4),
    ("worker-media-1", "merge_and_qc", 16, 2.2),
    ("worker-gpu-1", "upscale_4k", 6, 2.5),
]

task_rows = []
subtask_rows = []
worker_rows = []

for i in range(minutes):
    ts = start_min + i * 60
    # Smooth wave + a realistic traffic spike around 65% of the window
    phase = i / max(1, minutes - 1)
    wave = 1.0 + 0.25 * math.sin(phase * math.pi * 4)
    spike = 1.0 + 1.35 * math.exp(-((phase - 0.68) ** 2) / 0.008)
    load = wave * spike

    # 1. Task dimension
    for fname, base_rpm, base_q, base_e, err_prob in flows:
        total = max(2, int(base_rpm * load * random.uniform(0.85, 1.15)))
        failed = int(total * err_prob * (2.2 if spike > 1.4 else 1.0))
        cancelled = 1 if random.random() < 0.08 else 0
        succeeded = max(0, total - failed - cancelled)

        running = round(max(1, (total / 60.0) * base_e * random.uniform(0.9, 1.15)), 1)
        overdue = round(max(0, (spike - 1.25) * base_rpm * 0.9 * random.uniform(0.8, 1.2)), 1)
        scheduled = round(random.uniform(2, 9), 1)

        q_samples = sample_lognormal(total, base_q * (spike ** 1.6), 0.65)
        e_samples = sample_lognormal(total, base_e * (1.0 + (spike - 1.0) * 0.25), 0.45)

        task_rows.append((
            ts, "demo-seed", fname,
            succeeded, failed, cancelled,
            running, overdue, scheduled,
            make_buckets(QUEUE_BOUNDS, q_samples),
            make_buckets(EXEC_BOUNDS, e_samples),
        ))

    # 2. Subtask dimension
    for fname, sname, proto, base_q, base_e, is_async in subtasks:
        n = max(2, int(22 * load * random.uniform(0.85, 1.15)))
        q_samples = sample_lognormal(n, base_q * (spike ** 1.7), 0.6)
        e_samples = sample_lognormal(n, base_e * (1.0 + (spike - 1.0) * 0.2), 0.45)

        if is_async:
            running = round(random.uniform(1, 3) * wave, 1)
            waiting = round(max(1, (n / 60.0) * base_e * random.uniform(0.9, 1.15)), 1)
        else:
            running = round(max(1, (n / 60.0) * base_e * 2.2 * random.uniform(0.85, 1.15)), 1)
            waiting = 0.0

        busy = 0
        if proto == "remoteFunc" and sname in ("render_video", "upscale_4k"):
            busy = int(max(0, (spike - 1.15) * 14 * random.uniform(0.7, 1.3)))

        subtask_rows.append((
            ts, "demo-seed", fname, sname, proto,
            running, waiting, busy, 0.0,
            make_buckets(QUEUE_BOUNDS, q_samples),
            make_buckets(EXEC_BOUNDS, e_samples),
        ))

    # Engine receiver internal queue depth
    recv_depth = round(max(0, (spike - 1.0) * 48 + random.uniform(2, 12)), 1)
    subtask_rows.append((
        ts, "demo-seed", "_engine", "_receiver", "_all",
        0.0, 0.0, 0, recv_depth,
        make_buckets(QUEUE_BOUNDS, []),
        make_buckets(EXEC_BOUNDS, []),
    ))

    # 3. RemoteFunc Worker dimension
    for nid, fn, max_conc, base_dur in workers:
        calls = max(2, int(24 * load * random.uniform(0.85, 1.15)))
        sat_ratio = min(1.0, (0.38 * load * random.uniform(0.88, 1.12)))
        active = round(min(max_conc, max(0.0, max_conc * sat_ratio)), 1)

        busy_cnt = int(calls * max(0.0, sat_ratio - 0.72) * 0.9)
        err_cnt = int(calls * (0.015 if sat_ratio < 0.85 else 0.045))
        ok_cnt = max(0, calls - busy_cnt - err_cnt)
        call_samples = sample_lognormal(calls, base_dur * (1.0 + max(0.0, sat_ratio - 0.6) * 0.8), 0.5)

        worker_rows.append((
            ts, "demo-seed", nid, fn,
            ok_cnt, busy_cnt, err_cnt,
            0, 0, 0,
            active, float(max_conc),
            make_buckets(EXEC_BOUNDS, call_samples),
        ))

    # Cluster-level failover counters per congested func
    for fn in ("render_video", "upscale_4k"):
        fo_retry = int(max(0, (spike - 1.15) * 10 * random.uniform(0.7, 1.3)))
        fo_ok = int(fo_retry * 0.72)
        fo_exh = max(0, fo_retry - fo_ok)
        worker_rows.append((
            ts, "demo-seed", "_cluster", fn,
            0, 0, 0,
            fo_retry, fo_ok, fo_exh,
            0.0, 0.0,
            make_buckets(EXEC_BOUNDS, []),
        ))

cur.executemany("""
INSERT OR REPLACE INTO monitor_task_bucket (
    bucket_ts, instance_id, task_name,
    succeeded_count, failed_count, cancelled_count,
    running_max, pending_overdue_max, pending_scheduled_max,
    queue_buckets, exec_buckets
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""", task_rows)

cur.executemany("""
INSERT OR REPLACE INTO monitor_subtask_bucket (
    bucket_ts, instance_id, task_name, subtask_name, protocol,
    running_max, waiting_max, busy_requeue_count, receiver_depth_max,
    queue_buckets, exec_buckets
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""", subtask_rows)

cur.executemany("""
INSERT OR REPLACE INTO monitor_worker_bucket (
    bucket_ts, instance_id, node_id, func_name,
    call_ok_count, call_busy_count, call_error_count,
    failover_busy_retry, failover_ok, failover_exhausted,
    active_max, max_conc, call_buckets
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""", worker_rows)

conn.commit()
conn.close()
print(f"[seed-monitor] seeded {len(task_rows)} task buckets, {len(subtask_rows)} subtask buckets, {len(worker_rows)} worker buckets ({minutes}m) into {db_path}")
PY
