# Streaming chat bridge

A small business chat app that runs on the host machine and talks to Claude Code
running inside a sandbox VM. The two sides communicate only through a mounted
folder, so no network ports between host and VM are needed.

```
browser --POST /api/chat--------> host/server.py --> shared/inbox/<job>.json
browser <--SSE /api/stream/<job>-- host/server.py <-- shared/streams/<job>.jsonl
                                                          ^
                                    sandbox/worker.py ----+  (runs `claude -p`, streams events)
```

## Layout

- `host/server.py` - web server: accepts messages, tails stream files, forwards them as Server-Sent Events
- `host/index.html` - chat UI
- `sandbox/worker.py` - runs Claude Code headless and writes events to the shared folder

Python standard library only.

## Run

Host:

```
SHARED_DIR=/path/to/mounted/folder python3 host/server.py
```

Then open http://127.0.0.1:8080

Sandbox (same folder, as seen from inside the VM):

```
SHARED_DIR=/mnt/shared python3 sandbox/worker.py
```

## Worker settings (environment variables)

| Variable | Default | Purpose |
|---|---|---|
| `SHARED_DIR` | `/mnt/shared` | Mounted folder used as the message queue |
| `CLAUDE_WORKDIR` | `$SHARED_DIR/workspace` | Folder Claude Code works in |
| `CLAUDE_ALLOWED_TOOLS` | `Read,Grep,Glob` | Tools Claude may use (read-only by default) |
| `CLAUDE_SYSTEM_PROMPT` | empty | Extra system prompt text |
| `MAX_PARALLEL` | `2` | Chats answered at the same time |
| `JOB_TIMEOUT` | `600` | Seconds before a job is stopped |
| `STATE_DIR` | `~/.chatbridge` | Where chat-to-session mappings are stored |

Host settings: `SHARED_DIR` (default `./shared`), `BIND` (default `127.0.0.1`), `PORT` (default `8080`).

## Notes

- Check the Claude Code flags used in `worker.py` against `claude --help` for your installed version.
- The server has no login. Keep it on localhost or put it behind your SSO or reverse proxy.
- Treat chat users as untrusted: keep `CLAUDE_ALLOWED_TOOLS` tight and keep secrets out of the sandbox.
- If streaming looks delayed, the VM shared-folder cache is the usual cause; adjust the mount's cache setting.
