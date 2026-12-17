#!/usr/bin/env python3
"""
Host side of the chat bridge. Standard library only.

  browser --POST /api/chat--------> server.py --writes--> shared/inbox/<job>.json
  browser <--SSE /api/stream/<job>-- server.py <--tails-- shared/streams/<job>.jsonl

The sandbox worker (worker.py) picks up inbox files, runs Claude Code, and
appends one JSON event per line to the stream file. This server tails that
file and forwards each complete line to the browser as a Server-Sent Event.

Run:
    SHARED_DIR=/path/to/mounted/folder python3 server.py
"""
import json
import os
import re
import sys
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SHARED = Path(os.environ.get("SHARED_DIR", "./shared")).resolve()
BIND = os.environ.get("BIND", "127.0.0.1")  # keep on localhost unless behind your SSO/reverse proxy
PORT = int(os.environ.get("PORT", "8080"))

POLL_SECONDS = 0.25       # how often to look for new lines in a stream file
START_TIMEOUT = 30        # worker must create the stream file within this time
IDLE_TIMEOUT = 900        # hard cap on silence from a running job
OFFLINE_GRACE = 60        # silence this long + dead worker heartbeat = give up
KEEPALIVE_SECONDS = 15
HEARTBEAT_MAX_AGE = 15
MAX_BODY_BYTES = 100_000
MAX_MESSAGE_CHARS = 20_000
KEEP_STREAMS_DAYS = 7

INBOX = SHARED / "inbox"
STREAMS = SHARED / "streams"
INDEX = Path(__file__).with_name("index.html")

ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
STREAM_ROUTE = re.compile(r"/api/stream/([A-Za-z0-9_-]{1,64})")

_hb = {"value": None, "changed": 0.0}


def worker_online():
    """True while the worker's heartbeat file keeps changing.

    Uses this machine's clock to time changes, so clock skew between the host
    and the VM does not matter.
    """
    try:
        value = (SHARED / "worker.heartbeat").read_text()
    except OSError:
        return False
    if value != _hb["value"]:
        _hb["value"], _hb["changed"] = value, time.time()
    return time.time() - _hb["changed"] < HEARTBEAT_MAX_AGE


def is_terminal(line: bytes) -> bool:
    try:
        return json.loads(line).get("type") in ("done", "error")
    except (ValueError, AttributeError):
        return False


def prune_old_streams():
    cutoff = time.time() - KEEP_STREAMS_DAYS * 86400
    for p in STREAMS.glob("*.jsonl"):
        try:
            if p.stat().st_mtime < cutoff:
                p.unlink()
        except OSError:
            pass


class Handler(BaseHTTPRequestHandler):
    server_version = "BizChat/1.0"

    # ---------- helpers ----------
    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------- routes ----------
    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/":
            body = INDEX.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/status":
            self._json(200, {"worker_online": worker_online()})
        else:
            m = STREAM_ROUTE.fullmatch(path)
            if m:
                self._stream(m.group(1))
            else:
                self._json(404, {"error": "Not found"})

    def do_POST(self):
        if self.path.split("?", 1)[0] != "/api/chat":
            return self._json(404, {"error": "Not found"})

        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY_BYTES:
            return self._json(413, {"error": "Message too large"})
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            return self._json(400, {"error": "Invalid JSON"})

        message = str(body.get("message", "")).strip()
        if not message:
            return self._json(400, {"error": "Message is empty"})
        if len(message) > MAX_MESSAGE_CHARS:
            return self._json(413, {"error": f"Message is over {MAX_MESSAGE_CHARS} characters"})

        conv = str(body.get("conversation_id") or "")
        if not ID_RE.match(conv):
            conv = uuid.uuid4().hex

        if not worker_online():
            return self._json(503, {"error": "The worker in the sandbox is offline. Start worker.py and try again."})

        job_id = uuid.uuid4().hex
        job = {"conversation_id": conv, "message": message, "created": time.time()}
        tmp = INBOX / f"{job_id}.json.tmp"
        tmp.write_text(json.dumps(job), encoding="utf-8")
        os.replace(tmp, INBOX / f"{job_id}.json")  # atomic: worker never sees a partial file
        self._json(202, {"job_id": job_id, "conversation_id": conv})

    # ---------- SSE ----------
    def _stream(self, job_id):
        path = STREAMS / f"{job_id}.jsonl"
        try:  # EventSource resends the last id it saw after a reconnect
            start = max(0, int(self.headers.get("Last-Event-ID") or 0))
        except ValueError:
            start = 0

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        state = {"last_write": time.time()}

        def send(raw: bytes):
            self.wfile.write(raw)
            self.wfile.flush()
            state["last_write"] = time.time()

        def send_error(msg):
            send(b"data: " + json.dumps({"type": "error", "message": msg}).encode() + b"\n\n")

        read_pos = consumed = start
        buf = b""
        started = last_data = time.time()
        try:
            while True:
                now = time.time()
                chunk = b""
                exists = path.exists()
                if exists:
                    with open(path, "rb") as f:
                        f.seek(read_pos)
                        chunk = f.read()

                if chunk:
                    read_pos += len(chunk)
                    buf += chunk
                    last_data = now
                    while b"\n" in buf:  # only forward complete lines
                        line, buf = buf.split(b"\n", 1)
                        consumed += len(line) + 1
                        if not line.strip():
                            continue
                        send(f"id: {consumed}\n".encode() + b"data: " + line + b"\n\n")
                        if is_terminal(line):
                            return
                    continue

                if not exists and now - started > START_TIMEOUT:
                    return send_error("The worker did not pick up this message in time.")
                if exists and now - last_data > OFFLINE_GRACE and not worker_online():
                    return send_error("The worker went offline while answering.")
                if exists and now - last_data > IDLE_TIMEOUT:
                    return send_error("Timed out waiting for the worker.")
                if now - state["last_write"] > KEEPALIVE_SECONDS:
                    send(b": ping\n\n")
                time.sleep(POLL_SECONDS)
        except (BrokenPipeError, ConnectionResetError):
            return  # browser went away


def main():
    INBOX.mkdir(parents=True, exist_ok=True)
    STREAMS.mkdir(parents=True, exist_ok=True)
    prune_old_streams()
    server = ThreadingHTTPServer((BIND, PORT), Handler)
    print(f"Chat server on http://{BIND}:{PORT}  shared folder: {SHARED}", file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
