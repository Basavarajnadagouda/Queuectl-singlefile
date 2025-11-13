#!/usr/bin/env python3
"""
queuectl.py - CLI background job queue with workers, retries, exponential backoff, DLQ, and persistence.

Usage examples:
  python queuectl.py enqueue '{"id":"job1","command":"sleep 2","max_retries":3}'
  python queuectl.py worker start --count 3
  python queuectl.py worker stop
  python queuectl.py status
  python queuectl.py list --state pending
  python queuectl.py dlq list
  python queuectl.py dlq retry job1
  python queuectl.py config set max_retries 5
  python queuectl.py config show
"""
import argparse
import sqlite3
import json
import os
import sys
import time
import datetime
import threading
import subprocess
import uuid
import signal

DB_PATH = os.path.join(os.getcwd(), "queuectl.db")
PID_FILE = os.path.join(os.getcwd(), "queuectl.worker.pid")
STOP_FILE = os.path.join(os.getcwd(), "queuectl.worker.stop")

DEFAULT_CONFIG = {
    "max_retries": 3,
    "backoff_base": 2,
    "worker_poll_interval": 1.0  # seconds
}

# ---------------------------
# Database helpers
# ---------------------------
def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)  # autocommit off with explicit BEGIN
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_conn()
    cur = conn.cursor()
    cur.executescript("""
    BEGIN;
    CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        command TEXT NOT NULL,
        state TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        next_attempt_at TEXT,
        last_error TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_jobs_state_next ON jobs(state, next_attempt_at);
    CREATE TABLE IF NOT EXISTS config (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS job_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT,
        timestamp TEXT,
        output TEXT
    );
    COMMIT;
    """)
    # ensure defaults exist
    for k, v in DEFAULT_CONFIG.items():
        set_config(k, v, conn=conn, ensure=True)
    conn.close()

def set_config(key, value, conn=None, ensure=False):
    close_conn = False
    if conn is None:
        conn = get_conn()
        close_conn = True
    cur = conn.cursor()
    # store JSON value for generality
    cur.execute("BEGIN;")
    cur.execute("INSERT OR REPLACE INTO config(key, value) VALUES(?, ?)", (key, json.dumps(value)))
    conn.commit()
    if close_conn:
        conn.close()

def get_config(key, default=None):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT value FROM config WHERE key=?", (key,))
    row = cur.fetchone()
    conn.close()
    if row:
        try:
            return json.loads(row["value"])
        except:
            return row["value"]
    return default

# ---------------------------
# Job helpers
# ---------------------------
def now_iso():
    return datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

def enqueue_job(job_json):
    # job_json can be either a JSON string or dict
    if isinstance(job_json, str):
        job = json.loads(job_json)
    else:
        job = job_json
    conn = get_conn()
    cur = conn.cursor()
    job_id = job.get("id") or str(uuid.uuid4())
    command = job.get("command")
    if not command:
        raise ValueError("command is required")
    state = job.get("state","pending")
    attempts = int(job.get("attempts",0))
    max_retries = int(job.get("max_retries", get_config("max_retries", DEFAULT_CONFIG["max_retries"])))
    created_at = job.get("created_at", now_iso())
    updated_at = job.get("updated_at", created_at)
    next_attempt_at = job.get("next_attempt_at", None)
    if next_attempt_at is None:
        next_attempt_at = created_at
    cur.execute("BEGIN;")
    cur.execute("""
        INSERT OR REPLACE INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at, next_attempt_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (job_id, command, state, attempts, max_retries, created_at, updated_at, next_attempt_at))
    conn.commit()
    conn.close()
    print(f"Enqueued job {job_id}")
    return job_id

def list_jobs(state=None):
    conn = get_conn()
    cur = conn.cursor()
    if state:
        cur.execute("SELECT * FROM jobs WHERE state=? ORDER BY created_at", (state,))
    else:
        cur.execute("SELECT * FROM jobs ORDER BY created_at")
    rows = cur.fetchall()
    conn.close()
    return [dict(r) for r in rows]

def job_summary():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state")
    rows = cur.fetchall()
    cur.execute("SELECT COUNT(*) as w FROM job_logs")
    logs = cur.fetchone()
    conn.close()
    return {r["state"]: r["cnt"] for r in rows}

def get_job(job_id):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None

def log_job_output(job_id, output):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("BEGIN;")
    cur.execute("INSERT INTO job_logs (job_id, timestamp, output) VALUES (?, ?, ?)", (job_id, now_iso(), output))
    conn.commit()
    conn.close()

# ---------------------------
# Worker / executor logic
# ---------------------------
class WorkerManager:
    def __init__(self, count=1):
        self.count = count
        self.threads = []
        self.stop_event = threading.Event()
        self.threads_lock = threading.Lock()

    def start(self):
        print(f"Starting {self.count} worker(s)...")
        # write PID file
        with open(PID_FILE, "w") as f:
            f.write(str(os.getpid()))
        # ensure STOP_FILE removed
        try:
            if os.path.exists(STOP_FILE):
                os.remove(STOP_FILE)
        except Exception:
            pass
        for i in range(self.count):
            t = threading.Thread(target=self.worker_loop, args=(i+1,), daemon=True)
            self.threads.append(t)
            t.start()
        # join until stop
        try:
            while any(t.is_alive() for t in self.threads):
                time.sleep(0.5)
                # check for external stop file
                if os.path.exists(STOP_FILE):
                    print("Stop signal file detected. Initiating graceful shutdown...")
                    self.stop()
        except KeyboardInterrupt:
            print("KeyboardInterrupt received. Initiating graceful shutdown...")
            self.stop()
        # cleanup pid file
        try:
            if os.path.exists(PID_FILE):
                os.remove(PID_FILE)
        except:
            pass
        print("All workers stopped.")

    def stop(self):
        self.stop_event.set()
        # wait for threads to finish
        for t in self.threads:
            t.join(timeout=5)

    def worker_loop(self, worker_id):
        print(f"[worker-{worker_id}] started")
        poll_interval = float(get_config("worker_poll_interval", DEFAULT_CONFIG["worker_poll_interval"]))
        backoff_base = float(get_config("backoff_base", DEFAULT_CONFIG["backoff_base"]))
        while not self.stop_event.is_set():
            job = self.reserve_job()
            if not job:
                # no job ready, sleep
                time.sleep(poll_interval)
                # also check for external stop file
                if os.path.exists(STOP_FILE):
                    print(f"[worker-{worker_id}] stop file present, shutting down")
                    break
                continue
            job_id = job["id"]
            print(f"[worker-{worker_id}] picked job {job_id} (attempt {job['attempts']}) -> command: {job['command']}")
            # execute job
            try:
                res = subprocess.run(job["command"], shell=True, capture_output=True, text=True)
                output = ""
                if res.stdout:
                    output += f"STDOUT:\n{res.stdout}\n"
                if res.stderr:
                    output += f"STDERR:\n{res.stderr}\n"
                log_job_output(job_id, output)
                if res.returncode == 0:
                    # success
                    self.mark_job_completed(job_id)
                    print(f"[worker-{worker_id}] job {job_id} completed successfully")
                else:
                    # failure -> retry logic
                    self.handle_job_failure(job, f"Exit code {res.returncode}. {res.stderr.strip()}")
                    print(f"[worker-{worker_id}] job {job_id} failed with exit code {res.returncode}")
            except Exception as e:
                self.handle_job_failure(job, str(e))
                print(f"[worker-{worker_id}] job {job_id} exception: {e}")
            # if stop requested, break (after finishing current job)
            if os.path.exists(STOP_FILE) or self.stop_event.is_set():
                print(f"[worker-{worker_id}] shutting down gracefully after finishing job")
                break
        print(f"[worker-{worker_id}] exited")

    def reserve_job(self):
        """
        Atomically pick one pending job that is ready (next_attempt_at <= now)
        and mark it as processing. Returns the job row or None.
        """
        conn = get_conn()
        cur = conn.cursor()
        try:
            now = now_iso()
            cur.execute("BEGIN IMMEDIATE;")  # obtain a write lock to avoid races
            # Pick one pending job ready to run
            cur.execute("""
                SELECT * FROM jobs
                WHERE state = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY created_at
                LIMIT 1
            """, (now,))
            row = cur.fetchone()
            if not row:
                conn.commit()
                return None
            job_id = row["id"]
            # attempt to set to processing only if still pending (double-check)
            cur.execute("""
                UPDATE jobs SET state='processing', updated_at=?, next_attempt_at=NULL
                WHERE id=? AND state='pending'
            """, (now, job_id))
            if cur.rowcount == 0:
                # race lost
                conn.commit()
                return None
            conn.commit()
            # fetch updated row
            cur.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
            job = cur.fetchone()
            return dict(job)
        except sqlite3.OperationalError as e:
            try:
                conn.rollback()
            except:
                pass
            return None
        finally:
            conn.close()

    def mark_job_completed(self, job_id):
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("BEGIN;")
        cur.execute("UPDATE jobs SET state='completed', updated_at=? WHERE id=?", (now_iso(), job_id))
        conn.commit()
        conn.close()

    def handle_job_failure(self, job, error_text):
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("BEGIN;")
        # increment attempts
        attempts = int(job["attempts"] or 0) + 1
        max_retries = int(job["max_retries"] or get_config("max_retries", DEFAULT_CONFIG["max_retries"]))
        backoff_base = float(get_config("backoff_base", DEFAULT_CONFIG["backoff_base"]))
        if attempts > max_retries:
            # move to dead
            cur.execute("UPDATE jobs SET state='dead', attempts=?, last_error=?, updated_at=? WHERE id=?", (attempts, error_text, now_iso(), job["id"]))
            print(f"[worker] job {job['id']} moved to DLQ (dead) after {attempts-1} retries")
        else:
            # schedule retry with exponential backoff
            delay_seconds = backoff_base ** attempts
            next_attempt = (datetime.datetime.utcnow() + datetime.timedelta(seconds=delay_seconds)).replace(microsecond=0).isoformat() + "Z"
            cur.execute("UPDATE jobs SET state='pending', attempts=?, last_error=?, next_attempt_at=?, updated_at=? WHERE id=?", (attempts, error_text, next_attempt, now_iso(), job["id"]))
            print(f"[worker] job {job['id']} scheduled to retry at {next_attempt} (attempt {attempts}/{max_retries})")
        conn.commit()
        conn.close()

# ---------------------------
# Command handlers
# ---------------------------
def cmd_enqueue(args):
    try:
        j = json.loads(args.job_string)
    except json.JSONDecodeError:
        # maybe user passed plain command string; create a job
        # allow: queuectl enqueue "sleep 2"
        j = {"command": args.job_string}
    enqueue_job(j)

def cmd_worker(args):
    if args.action == "start":
        count = max(1, args.count or 1)
        wm = WorkerManager(count=count)
        wm.start()
    elif args.action == "stop":
        # create stop file to signal running workers; then wait for pid to vanish
        if os.path.exists(STOP_FILE):
            print("Stop signal already present.")
        else:
            open(STOP_FILE, "w").close()
            print("Stop signal written.")
        # attempt to wait for pid
        if os.path.exists(PID_FILE):
            try:
                with open(PID_FILE) as f:
                    pid = int(f.read().strip())
                print(f"Signalled worker process (pid={pid}). Waiting up to 10s for it to exit...")
                for _ in range(20):
                    if not is_process_running(pid):
                        print("Worker process exited.")
                        break
                    time.sleep(0.5)
                else:
                    print("Worker process still running. You can kill it manually if needed.")
            except Exception as e:
                print("Could not read pid file:", e)
        else:
            print("No PID file found. If workers are running in foreground, stop them with Ctrl+C.")

def is_process_running(pid):
    try:
        # cross-platform check
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:
        return True
    return True

def cmd_status(args):
    summary = job_summary()
    total = sum(summary.values()) if summary else 0
    print("Job summary:")
    for state in ["pending", "processing", "completed", "failed", "dead"]:
        print(f"  {state}: {summary.get(state, 0)}")
    # show active worker PID if present
    if os.path.exists(PID_FILE):
        try:
            with open(PID_FILE) as f:
                pid = f.read().strip()
            print(f"Worker PID file: {PID_FILE} (pid={pid})")
        except:
            pass
    else:
        print("No worker PID file found (workers probably not running or run in foreground).")

def cmd_list(args):
    rows = list_jobs(state=args.state)
    if not rows:
        print("No jobs found.")
        return
    for r in rows:
        print(json.dumps(r, indent=2))

def cmd_dlq(args):
    if args.action == "list":
        rows = list_jobs(state="dead")
        if not rows:
            print("DLQ empty.")
            return
        for r in rows:
            print(json.dumps(r, indent=2))
    elif args.action == "retry":
        job_id = args.job_id
        job = get_job(job_id)
        if not job:
            print("Job not found:", job_id)
            return
        if job["state"] != "dead":
            print("Job is not in DLQ (dead). Current state:", job["state"])
            return
        # Reset attempts and set to pending
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("BEGIN;")
        cur.execute("UPDATE jobs SET state='pending', attempts=0, last_error=NULL, next_attempt_at=?, updated_at=? WHERE id=?", (now_iso(), now_iso(), job_id))
        conn.commit()
        conn.close()
        print(f"Job {job_id} requeued from DLQ.")

def cmd_config(args):
    if args.action == "set":
        key = args.key
        # attempt to parse value as JSON literal (int/float/bool), otherwise string
        try:
            val = json.loads(args.value)
        except:
            val = args.value
        set_config(key, val)
        print(f"Config {key} set to {val}")
    elif args.action == "show":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT key, value FROM config ORDER BY key")
        rows = cur.fetchall()
        conn.close()
        for r in rows:
            try:
                v = json.loads(r["value"])
            except:
                v = r["value"]
            print(f"{r['key']}: {v}")

# ---------------------------
# Small test helpers
# ---------------------------
def create_sample_jobs():
    # create some sample jobs for quick testing
    enqueue_job({"id":"job_sleep_1","command":"sleep 1 && echo done 1","max_retries":2})
    enqueue_job({"id":"job_fail_1","command":"bash -c 'exit 2'","max_retries":2})
    enqueue_job({"id":"job_echo","command":"echo HelloWorld","max_retries":1})

# ---------------------------
# CLI wiring
# ---------------------------
def build_parser():
    p = argparse.ArgumentParser(prog="queuectl", description="Simple job queue CLI")
    sub = p.add_subparsers(dest="cmd")

    # enqueue
    pe = sub.add_parser("enqueue", help="Enqueue a job. Pass a JSON string or a command.")
    pe.add_argument("job_string", help='Either a JSON job ({"id":..,"command":..}) or plain command string')
    pe.set_defaults(func=cmd_enqueue)

    # worker
    pw = sub.add_parser("worker", help="Manage workers")
    pw_sub = pw.add_subparsers(dest="action")
    pw_start = pw_sub.add_parser("start", help="Start worker(s) in foreground")
    pw_start.add_argument("--count", type=int, default=1, help="Number of worker threads to start")
    pw_start.set_defaults(func=cmd_worker, action="start")
    pw_stop = pw_sub.add_parser("stop", help="Signal worker(s) to stop gracefully")
    pw_stop.set_defaults(func=cmd_worker, action="stop")

    # status
    ps = sub.add_parser("status", help="Show job states & worker status")
    ps.set_defaults(func=cmd_status)

    # list
    pl = sub.add_parser("list", help="List jobs (optionally by state)")
    pl.add_argument("--state", choices=["pending","processing","completed","failed","dead"], help="Filter by state")
    pl.set_defaults(func=cmd_list)

    # dlq
    pd = sub.add_parser("dlq", help="Dead Letter Queue operations")
    pd_sub = pd.add_subparsers(dest="action")
    pd_list = pd_sub.add_parser("list", help="List DLQ jobs")
    pd_list.set_defaults(func=cmd_dlq, action="list")
    pd_retry = pd_sub.add_parser("retry", help="Retry a job from DLQ")
    pd_retry.add_argument("job_id")
    pd_retry.set_defaults(func=cmd_dlq, action="retry")

    # config
    pc = sub.add_parser("config", help="Manage config")
    pc_sub = pc.add_subparsers(dest="action")
    pc_set = pc_sub.add_parser("set", help="Set config key")
    pc_set.add_argument("key")
    pc_set.add_argument("value")
    pc_set.set_defaults(func=cmd_config, action="set")
    pc_show = pc_sub.add_parser("show", help="Show config")
    pc_show.set_defaults(func=cmd_config, action="show")

    return p

def main():
    init_db()
    parser = build_parser()
    args = parser.parse_args()
    if not args.cmd:
        parser.print_help()
        return
    # dispatch
    if hasattr(args, "func"):
        args.func(args)
    else:
        parser.print_help()

if __name__ == "__main__":
    main()
