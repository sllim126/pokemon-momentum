#!/usr/bin/env python3
"""The business advisor's bridge: lets the store admin's Advisor page talk to Claude Code.

The advisor itself is a Claude Code skill on this server (~/.claude/skills/poke6s-advisor/). It
reads the owner's private goals and books in /home/adam/poke6s-books and searches the advice of
three card-business creators. A web page can't run Claude Code, so this small host service does.
It takes a question from the admin, runs `claude -p` with the skill, streams the answer back,
and keeps the conversations.

Where things live:
- Conversations: Records/advisor/chats.sqlite3 in poke6s-books (private, never in this repo).
- Claude's own session per conversation (`--resume`), so follow-ups keep the context.

Safety (the admin is LAN-only and signed-in; this is the layer behind it):
- Listens only on the Docker host address (172.17.0.1 by default), not the LAN or the internet.
- Every call except /healthz needs the shared token STOREFRONT_ADVISOR_TOKEN (read from the
  repo's .env, that one line only). The public store container has no token.
- Claude runs read-only: Read/Grep/Glob, the skill, and the skill's search script. No editing,
  no web, no other shell commands; .env, secrets and SSH keys are denied even for reading.
- The claude process gets a minimal environment, never this service's or .env's secrets.
- One question at a time; a second one while busy gets HTTP 409.

API (JSON; all but /healthz need "Authorization: Bearer <token>"):
    GET  /healthz                       {"ok": true}
    GET  /conversations                 [{id, title, updated, messages}]
    GET  /conversations/<id>            {id, title, messages: [{role, text, created}]}
    POST /conversations/<id>/delete     {"ok": true}
    POST /ask  {"conversation_id": id|null, "message": "..."}
         -> NDJSON stream, one event per line:
            {"type": "start", "conversation_id": id}
            {"type": "status", "text": "Searching the advice: ..."}
            {"type": "text", "text": "<piece of the answer>"}
            {"type": "done", "conversation_id": id}   or   {"type": "error", "text": "..."}

Run: deploy/advisor_bridge/poke6s-advisor-bridge.service (systemd user unit; README.md here).
"""
from __future__ import annotations

import hmac
import json
import os
import re
import sqlite3
import subprocess
import threading
import time
import uuid
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOME = Path(os.environ.get("HOME", "/home/adam"))
BOOKS = Path(os.environ.get("ADVISOR_BOOKS_DIR", HOME / "poke6s-books"))
ADVICE = Path(os.environ.get("ADVISOR_ADVICE_DIR",
                             HOME / "Downloads/ISI-Knowledge/05-Projects/Pokemon-Momentum/Channel-Advice"))
DB_PATH = Path(os.environ.get("ADVISOR_DB", BOOKS / "Records/advisor/chats.sqlite3"))
ENV_FILE = Path(os.environ.get("ADVISOR_ENV_FILE", "/opt/pokemon-momentum/.env"))
BIND = os.environ.get("ADVISOR_BRIDGE_BIND", "172.17.0.1")
PORT = int(os.environ.get("ADVISOR_BRIDGE_PORT", "8012"))
CLAUDE = os.environ.get("ADVISOR_CLAUDE_BIN", str(HOME / ".local/bin/claude"))
TIMEOUT_S = 600
MAX_QUESTION = 8000

SEARCH = "search_advice.py"
ALLOWED_TOOLS = [
    "Read", "Grep", "Glob", "Skill",
    # The skill's search, however Claude spells the path.
    f"Bash(python3 {HOME}/.claude/skills/poke6s-advisor/{SEARCH}:*)",
    f"Bash(python3 ~/.claude/skills/poke6s-advisor/{SEARCH}:*)",
]
DENIED_TOOLS = [
    "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch", "Agent",
    "Read(//opt/pokemon-momentum/.env)", "Read(//opt/pokemon-momentum/secrets/**)",
    "Read(//home/adam/poke6s-store/.env)", "Read(~/.ssh/**)", "Read(~/.claude/.credentials.json)",
]
SYSTEM_NOTE = (
    "You are answering in the Advisor window of the Poke6s store admin, a chat page. Follow the "
    "poke6s-advisor skill for every business question. You are read-only here: you cannot edit "
    "files. When the owner agrees to a to-do item or check-in note, write out the exact text and "
    "say it can be added from Claude Code. Keep answers short enough to read in a chat window. "
    "Format video links as Markdown links. Don't link to files on the server (the page can't open "
    "them): name them in backticks instead."
)

_busy = threading.Lock()


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")  # the admin's `when` filter format


def read_token() -> str:
    """STOREFRONT_ADVISOR_TOKEN from the environment, else that one line of .env."""
    token = os.environ.get("STOREFRONT_ADVISOR_TOKEN", "")
    if not token and ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            if line.startswith("STOREFRONT_ADVISOR_TOKEN="):
                token = line.split("=", 1)[1].strip().strip("'\"")
    return token


def db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS conversations (
            id TEXT PRIMARY KEY, title TEXT NOT NULL, session_id TEXT,
            created TEXT NOT NULL, updated TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY, conversation_id TEXT NOT NULL REFERENCES conversations(id),
            role TEXT NOT NULL, text TEXT NOT NULL, created TEXT NOT NULL);
    """)
    return conn


def claude_command(question: str, session_id: str, resume: bool) -> list[str]:
    cmd = [CLAUDE, "-p", question, "--output-format", "stream-json", "--verbose",
           "--include-partial-messages", "--append-system-prompt", SYSTEM_NOTE,
           "--add-dir", str(ADVICE), "--strict-mcp-config", "--mcp-config", '{"mcpServers": {}}',
           "--allowedTools", *ALLOWED_TOOLS, "--disallowedTools", *DENIED_TOOLS]
    cmd += ["--resume", session_id] if resume else ["--session-id", session_id]
    return cmd


def status_for(tool: dict) -> str | None:
    """A short line for the page while Claude works ("Searching the advice: refunds")."""
    name, args = tool.get("name"), tool.get("input") or {}
    if name == "Bash" and SEARCH in args.get("command", ""):
        m = re.search(r'search_advice\.py\s+"([^"]+)"', args["command"])
        return f"Searching the advice: {m.group(1)}" if m else "Searching the advice"
    if name == "Read":
        return f"Reading {Path(args.get('file_path', '')).name}"
    if name == "Skill":
        return "Opening the advisor's instructions"
    if name in ("Grep", "Glob"):
        return "Looking through the files"
    return None


class Handler(BaseHTTPRequestHandler):
    server_version = "poke6s-advisor-bridge"
    token = ""

    def log_message(self, fmt, *args):  # one short line per request; never the question text
        print(f"{now()} {self.address_string()} {fmt % args}", flush=True)

    # --- helpers -----------------------------------------------------------------------
    def send_json(self, value, status=200):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authorized(self) -> bool:
        sent = self.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        if self.token and sent and hmac.compare_digest(sent, self.token):
            return True
        self.send_json({"error": "not authorized"}, 401)
        return False

    def body(self) -> dict:
        length = min(int(self.headers.get("Content-Length") or 0), 64_000)
        try:
            return json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            return {}

    # --- routes ------------------------------------------------------------------------
    def do_GET(self):
        if self.path == "/healthz":
            return self.send_json({"ok": True, "token_set": bool(self.token)})
        if not self.authorized():
            return
        with db() as conn:
            if self.path == "/conversations":
                rows = conn.execute("""SELECT c.id, c.title, c.updated, COUNT(m.id) AS messages
                                       FROM conversations c LEFT JOIN messages m ON m.conversation_id = c.id
                                       GROUP BY c.id ORDER BY c.updated DESC LIMIT 200""").fetchall()
                return self.send_json([dict(r) for r in rows])
            m = re.fullmatch(r"/conversations/([0-9a-f-]{36})", self.path)
            if m:
                conv = conn.execute("SELECT id, title FROM conversations WHERE id = ?", (m.group(1),)).fetchone()
                if not conv:
                    return self.send_json({"error": "not found"}, 404)
                msgs = conn.execute("SELECT role, text, created FROM messages WHERE conversation_id = ? "
                                    "ORDER BY id", (conv["id"],)).fetchall()
                return self.send_json({**dict(conv), "messages": [dict(r) for r in msgs]})
        self.send_json({"error": "not found"}, 404)

    def do_POST(self):
        if not self.authorized():
            return
        m = re.fullmatch(r"/conversations/([0-9a-f-]{36})/delete", self.path)
        if m:
            with db() as conn:
                conn.execute("DELETE FROM messages WHERE conversation_id = ?", (m.group(1),))
                conn.execute("DELETE FROM conversations WHERE id = ?", (m.group(1),))
            return self.send_json({"ok": True})
        if self.path == "/ask":
            return self.ask(self.body())
        self.send_json({"error": "not found"}, 404)

    def ask(self, data: dict):
        question = str(data.get("message") or "").strip()[:MAX_QUESTION]
        conv_id = data.get("conversation_id") or None
        if not question:
            return self.send_json({"error": "empty question"}, 400)
        if not _busy.acquire(blocking=False):
            return self.send_json({"error": "The advisor is still answering another question."}, 409)
        try:
            self.run_claude(question, conv_id)
        finally:
            _busy.release()

    def run_claude(self, question: str, conv_id: str | None):
        with db() as conn:
            conv = conn.execute("SELECT * FROM conversations WHERE id = ?", (conv_id,)).fetchone() if conv_id else None
            if conv_id and not conv:
                return self.send_json({"error": "conversation not found"}, 404)
            if not conv:
                conv_id = str(uuid.uuid4())
                title = re.sub(r"\s+", " ", question)[:70]
                conn.execute("INSERT INTO conversations VALUES (?, ?, NULL, ?, ?)", (conv_id, title, now(), now()))
            conn.execute("INSERT INTO messages (conversation_id, role, text, created) VALUES (?, 'user', ?, ?)",
                         (conv_id, question, now()))
            session_id = (conv["session_id"] if conv else None)

        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

        def emit(event: dict):
            self.wfile.write((json.dumps(event) + "\n").encode())
            self.wfile.flush()

        new_session = session_id or str(uuid.uuid4())
        cmd = claude_command(question, new_session, resume=bool(session_id))
        env = {k: os.environ[k] for k in ("HOME", "USER", "LANG", "PATH") if k in os.environ}
        env.setdefault("PATH", f"{HOME}/.local/bin:/usr/local/bin:/usr/bin:/bin")
        proc = subprocess.Popen(cmd, cwd=BOOKS, env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        timer = threading.Timer(TIMEOUT_S, proc.kill)
        timer.start()
        answer, error, started = None, None, time.time()
        try:
            emit({"type": "start", "conversation_id": conv_id})
            for line in proc.stdout:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                kind = event.get("type")
                if kind == "stream_event":
                    ev = event.get("event", {})
                    delta = ev.get("delta", {}) if ev.get("type") == "content_block_delta" else {}
                    if delta.get("type") == "text_delta" and not event.get("parent_tool_use_id"):
                        emit({"type": "text", "text": delta.get("text", "")})
                    elif ev.get("type") == "message_start":
                        emit({"type": "text", "text": "\n\n"})  # keep separate turns apart
                elif kind == "assistant":
                    for block in event.get("message", {}).get("content", []):
                        if block.get("type") == "tool_use" and (text := status_for(block)):
                            emit({"type": "status", "text": text})
                elif kind == "result":
                    if event.get("is_error") or event.get("subtype") != "success":
                        error = event.get("result") or event.get("subtype") or "Claude stopped with an error."
                    else:
                        answer = event.get("result") or ""
            proc.wait()
            if answer is None and not error:
                error = ("The answer took too long and was stopped." if time.time() - started >= TIMEOUT_S
                         else "Claude Code stopped without an answer. Is it signed in on the server?")
        except (BrokenPipeError, ConnectionResetError):
            proc.kill()  # the page was closed: stop Claude too
            error = "The page closed before the answer finished."
        finally:
            timer.cancel()

        with db() as conn:
            if answer is not None:
                conn.execute("INSERT INTO messages (conversation_id, role, text, created) VALUES (?, 'assistant', ?, ?)",
                             (conv_id, answer, now()))
                conn.execute("UPDATE conversations SET session_id = ?, updated = ? WHERE id = ?",
                             (new_session, now(), conv_id))
            else:
                conn.execute("INSERT INTO messages (conversation_id, role, text, created) VALUES (?, 'error', ?, ?)",
                             (conv_id, error, now()))
                conn.execute("UPDATE conversations SET updated = ? WHERE id = ?", (now(), conv_id))
        try:
            emit({"type": "done", "conversation_id": conv_id} if answer is not None
                 else {"type": "error", "text": error, "conversation_id": conv_id})
        except (BrokenPipeError, ConnectionResetError):
            pass


def main():
    Handler.token = read_token()
    if not Handler.token:
        print("STOREFRONT_ADVISOR_TOKEN is not set (.env); every call will be refused.", flush=True)
    db().close()
    server = ThreadingHTTPServer((BIND, PORT), Handler)
    print(f"advisor bridge on http://{BIND}:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
