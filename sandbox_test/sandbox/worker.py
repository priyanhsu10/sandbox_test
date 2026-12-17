#!/usr/bin/env python3
"""
Sandbox side of the chat bridge. Standard library only.

Polls shared/inbox for jobs, runs Claude Code headless for each one, and
appends simplified events to shared/streams/<job>.jsonl, one JSON object per
line:

    {"type":"start"}
    {"type":"delta","text":"..."}        streamed answer text
    {"type":"tool","name":"Read"}        Claude started using a tool
    {"type":"done","session_id":"..."}   final event on success
    {"type":"error","message":"..."}     final event on failure

Each chat (conversation_id) maps to one Claude Code session, so follow-up
messages keep their context. Jobs for the same chat run one at a time.

Run (inside the sandbox):
    SHARED_DIR=/mnt/shared python3 worker.py
"""
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SHARED = Path(os.environ.get("SHARED_DIR", "/mnt/shared")).resolve()
STATE = Path(os.environ.get("STATE_DIR", "~/.chatbridge")).expanduser()  # keep on sandbox-local disk
WORKDIR = Path(os.environ.get("CLAUDE_WORKDIR", str(SHARED / "workspace"))).resolve()
CLAUDE_BIN = os.environ.get("CLAUDE_BIN", "claude")
ALLOWED_TOOLS = os.environ.get("CLAUDE_ALLOWED_TOOLS", "Read,Grep,Glob")  # read-only by default
SYSTEM_PROMPT = os.environ.get("CLAUDE_SYSTEM_PROMPT", "")
MAX_PARALLEL = int(os.environ.get("MAX_PARALLEL", "2"))
JOB_TIMEOUT = int(os.environ.get("JOB_TIMEOUT", "600"))
POLL_SECONDS = 0.5
HEARTBEAT_SECONDS = 2

INBOX = SHARED / "inbox"
PROCESSING = SHARED / "processing"
STREAMS = SHARED / "streams"

SAFE_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

active = set()  # conversation ids currently running
active_lock = threading.Lock()


class EventLog:
    """Append-only JSONL file that the host tails. One complete line per event."""

    def __init__(self, job_id):
        self.f = open(STREAMS / f"{job_id}.jsonl", "ab", buffering=0)

    def emit(self, kind, **data):
        line = json.dumps({"type": kind, **data}, ensure_ascii=False) + "\n"
        self.f.write(line.encode("utf-8"))  # single write() = whole line
        try:
            os.fsync(self.f.fileno())  # push through the shared-folder cache
        except OSError:
            pass

    def close(self):
        self.f.close()


class Sessions:
    """conversation_id -> Claude Code session_id, persisted on the sandbox disk."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        try:
            self.data = json.loads(path.read_text("utf-8"))
        except (OSError, ValueError):
            self.data = {}

    def get(self, conv):
        with self.lock:
            return self.data.get(conv)

    def set(self, conv, sid):
        with self.lock:
            self.data[conv] = sid
            self._save()

    def drop(self, conv):
        with self.lock:
            if self.data.pop(conv, None) is not None:
                self._save()

    def _save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data), encoding="utf-8")
        os.replace(tmp, self.path)


sessions = None  # set in main()


def run_once(job, log, session_id):
    """Run Claude Code once. Streams events to `log`. Returns a result dict."""
    cmd = [
        CLAUDE_BIN, "-p",
        "--output-format", "stream-json",
        "--verbose",                    # required for stream-json in -p mode
        "--include-partial-messages",   # token-level text deltas
        "--allowedTools", ALLOWED_TOOLS,
    ]
    if SYSTEM_PROMPT:
        cmd += ["--append-system-prompt", SYSTEM_PROMPT]
    if session_id:
        cmd += ["--resume", session_id]

    proc = subprocess.Popen(
        cmd, cwd=WORKDIR, text=True, encoding="utf-8", bufsize=1,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )

    out = {"ok": False, "got_result": False, "streamed": False,
           "session_id": None, "error": None, "timed_out": False}

    def on_timeout():
        out["timed_out"] = True
        proc.kill()

    timer = threading.Timer(JOB_TIMEOUT, on_timeout)
    timer.start()

    stderr_tail = []

    def drain_stderr():  # an unread stderr pipe can fill up and stall claude
        for line in proc.stderr:
            stderr_tail.append(line)
            del stderr_tail[:-30]

    threading.Thread(target=drain_stderr, daemon=True).start()

    try:  # prompt goes via stdin, so no quoting or length limits
        proc.stdin.write(job["message"])
        proc.stdin.close()
    except BrokenPipeError:
        pass

    for raw in proc.stdout:
        try:
            ev = json.loads(raw)
        except ValueError:
            continue
        kind = ev.get("type")

        if kind == "system" and ev.get("subtype") == "init":
            out["session_id"] = ev.get("session_id")

        elif kind == "stream_event":
            e = ev.get("event", {})
            etype = e.get("type")
            if etype == "content_block_delta" and e.get("delta", {}).get("type") == "text_delta":
                log.emit("delta", text=e["delta"]["text"])
                out["streamed"] = True
            elif etype == "content_block_start" and e.get("content_block", {}).get("type") == "tool_use":
                log.emit("tool", name=e["content_block"].get("name", "tool"))

        elif kind == "result":
            out["got_result"] = True
            out["session_id"] = ev.get("session_id") or out["session_id"]
            if ev.get("is_error"):
                out["error"] = ev.get("result") or "Claude Code reported an error."
            else:
                out["ok"] = True
                if not out["streamed"] and ev.get("result"):  # fallback if no partial events arrived
                    log.emit("delta", text=ev["result"])
                    out["streamed"] = True

    code = proc.wait()
    timer.cancel()

    if not out["got_result"]:
        if out["timed_out"]:
            out["error"] = f"Stopped after {JOB_TIMEOUT} seconds."
        else:
            tail = "".join(stderr_tail).strip()[-500:]
            out["error"] = tail or f"claude exited with code {code} and no result."
    return out


def process_job(path, job):
    job_id, conv = path.stem, job["conversation_id"]
    log = EventLog(job_id)
    try:
        log.emit("start")
        sid = sessions.get(conv)
        out = run_once(job, log, sid)

        # Resume failed before Claude ran at all (e.g. the sandbox was rebuilt and
        # the old session is gone): start a fresh session once.
        if sid and not out["ok"] and not out["got_result"] and not out["streamed"]:
            sessions.drop(conv)
            out = run_once(job, log, None)

        if out["ok"]:
            if out["session_id"]:
                sessions.set(conv, out["session_id"])
            log.emit("done", session_id=out["session_id"])
        else:
            log.emit("error", message=out["error"] or "Unknown error.")
    except Exception as exc:  # never leave the browser waiting
        log.emit("error", message=f"Worker error: {exc}")
    finally:
        log.close()
        path.unlink(missing_ok=True)
        with active_lock:
            active.discard(conv)


def reject(path, reason):
    log = EventLog(path.stem)
    log.emit("error", message=reason)
    log.close()
    path.unlink(missing_ok=True)


def recover():
    """Jobs left in processing/ were interrupted by a crash or restart."""
    for p in PROCESSING.glob("*.json"):
        reject(p, "The worker restarted before finishing. Please send your message again.")


def heartbeat():
    try:
        tmp = SHARED / "worker.heartbeat.tmp"
        tmp.write_text(str(time.time()))
        os.replace(tmp, SHARED / "worker.heartbeat")
    except OSError:
        pass


def poll_loop(pool):
    last_hb = 0.0
    while True:
        now = time.time()
        if now - last_hb >= HEARTBEAT_SECONDS:
            heartbeat()
            last_hb = now

        try:
            files = sorted(INBOX.glob("*.json"), key=lambda p: p.stat().st_mtime)
        except OSError:
            files = []

        for path in files:
            with active_lock:
                if len(active) >= MAX_PARALLEL:
                    break
            if not SAFE_ID.match(path.stem):
                continue
            try:
                job = json.loads(path.read_text("utf-8"))
                conv = job["conversation_id"]
                job["message"]
                if not SAFE_ID.match(conv):
                    raise ValueError("bad conversation id")
            except (OSError, ValueError, KeyError, TypeError):
                reject(path, "Malformed job file.")
                continue

            with active_lock:
                if conv in active:  # this chat is still answering; leave job queued
                    continue
                active.add(conv)
            claimed = PROCESSING / path.name
            try:
                os.replace(path, claimed)
            except OSError:
                with active_lock:
                    active.discard(conv)
                continue
            pool.submit(process_job, claimed, job)

        time.sleep(POLL_SECONDS)


def main():
    global sessions
    if not shutil.which(CLAUDE_BIN):
        sys.exit(f"Cannot find '{CLAUDE_BIN}'. Install Claude Code or set CLAUDE_BIN.")
    for d in (INBOX, PROCESSING, STREAMS, STATE, WORKDIR):
        d.mkdir(parents=True, exist_ok=True)
    sessions = Sessions(STATE / "sessions.json")
    recover()
    print(f"Worker running. shared={SHARED} workdir={WORKDIR} tools={ALLOWED_TOOLS}", file=sys.stderr)
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
        try:
            poll_loop(pool)
        except KeyboardInterrupt:
            print("Stopping.", file=sys.stderr)


if __name__ == "__main__":
    main()
