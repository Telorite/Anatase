#!/usr/bin/env python3
"""Black-box E2E gate: real bot binary vs mock Bot API + disposable PG.

Spawns the bot (TELOXIDE_API_URL -> local mock), feeds Telegram
updates through the mock's getUpdates, and gates numeric metrics:
polling readiness, ingest lag, 429 recovery, graceful-stop drain,
restart resume without duplicates, and queue ages (oldest pending
profile-refresh intent / voice job). A DB-outage phase measures
whether the update is recovered after PostgreSQL returns; the
result is reported but not gated, because offset-at-yield ingest
is a known structural limitation tracked in
docs/PROD_READY_GAP_12_14.md (#5) — the gate records it instead of
hiding it.

Env: E2E_BOT_BINARY, E2E_MIGRATE_BINARY (default: sibling of bot),
E2E_PSQL (prefix, e.g. "podman exec -i tg-ai-bot-postgres-dev psql"),
PG* connection settings (defaults: local dev cluster on 5433),
E2E_KEEP_DB=1 to keep the scratch database.
"""
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DB = "e2e_mock_gate"
CHAT_ID = -1002101
BOT_ID = 123456  # must match the TELOXIDE_TOKEN prefix used below
USER_BASE = 889900000

# Numeric gate thresholds (seconds unless noted).
GATE = {
    "readiness_s": 30.0,
    "ingest_lag_max_s": 10.0,
    "burst_drain_s": 60.0,
    "drain_sigterm_s": 15.0,
    "restart_readiness_s": 30.0,
    "oldest_pending_intent_age_s": 300.0,
    "errors_outside_outage": 0,
}
DB_B = DB + "_b"
CHAT_ID_B = CHAT_ID - 1
INSTANCE_ID = "nedonews"  # instance.id in config/llm_profiles.toml.example


def pg_env():
    env = dict(os.environ)
    env.setdefault("PGHOST", "127.0.0.1")
    env.setdefault("PGPORT", "5433")
    env.setdefault("PGUSER", "tg_ai_bot_dev")
    env["PGPASSWORD"] = os.environ.get("E2E_PGPASSWORD", "tg_ai_bot_dev")
    # CI (scripts/test.sh) provides TEST_DATABASE_URL; reuse its
    # cluster coordinates (the scratch database name stays ours).
    test_url = env.get("TEST_DATABASE_URL")
    if test_url:
        from urllib.parse import urlparse
        parsed = urlparse(test_url)
        if parsed.hostname:
            env["PGHOST"] = parsed.hostname
        if parsed.port:
            env["PGPORT"] = str(parsed.port)
        if parsed.username:
            env["PGUSER"] = parsed.username
        if parsed.password:
            env["PGPASSWORD"] = parsed.password
    return env


def psql_prefix():
    raw = os.environ.get("E2E_PSQL") or os.environ.get("REHEARSAL_PSQL")
    return shlex.split(raw) if raw else ["psql"]


def sql(query, db=DB, timeout=60):
    cmd = psql_prefix() + ["-XAt", "-v", "ON_ERROR_STOP=1",
                           "-U", pg_env()["PGUSER"], "-d", db, "-c", query]
    result = subprocess.run(cmd, env=pg_env(), capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError(f"psql failed: {result.stderr.strip()[:300]}")
    return result.stdout.strip()


class MockBotApi:
    def __init__(self):
        self.lock = threading.Condition()
        self.updates = []
        self.next_update_id = 900000
        self.effects = []
        self.get_updates_calls = 0
        self.http429_served = 0
        self.fail_429_remaining = 0
        self.max_offset_seen = 0
        self.forced = []
        # Deterministic consumer backpressure for the saturation
        # phase: profile-refresh workers resolve users via getChat
        # (and member lookups via getChatMember) per job. The latch
        # starts released; the saturation phase clears it to hold
        # consumers, and MUST set it again in a finally block. The
        # wait timeout is a failsafe only (a hung harness thread with
        # the server alive): workers unstick after 180s instead of
        # hanging forever; past that the phase's own 150s drained
        # bound has already failed honestly.
        self.refresh_latch = threading.Event()
        self.refresh_latch.set()

    def enqueue(self, kind_payload):
        with self.lock:
            self.next_update_id += 1
            update = {"update_id": self.next_update_id}
            update.update(kind_payload)
            self.updates.append(update)
            self.lock.notify_all()
            return self.next_update_id, time.monotonic()

    def force_redeliver(self, updates):
        """Deliver these exact updates on the next getUpdates call,
        regardless of the bot's offset watermark (Telegram redelivery
        after a crash before offset confirmation)."""
        with self.lock:
            self.forced = list(updates)
            self.lock.notify_all()

    def message_update(self, message_id, user_id, text, chat_id=CHAT_ID):
        now = int(time.time())
        return self.enqueue({"message": {
            "message_id": message_id,
            "date": now,
            "chat": {"id": chat_id, "type": "supergroup", "title": "E2E synthetic"},
            "from": {"id": user_id, "is_bot": False, "first_name": "E2E"},
            "text": text,
        }})

    def handle(self, method, payload):
        # refresh_profile resolves users via getChat (and member
        # lookups via getChatMember); holding the latch keeps the
        # profile-refresh consumers parked until the harness releases
        # them, so queue overflow is deterministic at any ingest rate.
        if method.lower() in ("getchatmember", "getchat"):
            self.refresh_latch.wait(timeout=180)
        with self.lock:
            self.effects.append((method, payload, time.monotonic()))
            method = method.lower()
            if method == "getupdates":
                self.get_updates_calls += 1
                offset = int(payload.get("offset") or 0)
                self.max_offset_seen = max(self.max_offset_seen, offset)
                if self.fail_429_remaining > 0:
                    self.fail_429_remaining -= 1
                    self.http429_served += 1
                    return 429, {"ok": False, "error_code": 429,
                                 "description": "Too Many Requests: retry after 1",
                                 "parameters": {"retry_after": 1}}
                if self.forced:
                    ready, self.forced = self.forced, []
                    return 200, {"ok": True, "result": ready}
                # Long-poll: wait (releasing the lock) until updates
                # arrive or the requested timeout elapses, capped so
                # control changes (429 injection) stay responsive.
                timeout_s = min(float(payload.get("timeout") or 0), 5.0)
                deadline = time.monotonic() + timeout_s
                while True:
                    ready = [u for u in self.updates if u["update_id"] >= offset]
                    if ready or time.monotonic() >= deadline:
                        return 200, {"ok": True, "result": ready}
                    self.lock.wait(timeout=min(deadline - time.monotonic(), 1.0))
            if method == "getme":
                return 200, {"ok": True, "result": {
                    "id": BOT_ID, "is_bot": True, "first_name": "Mock",
                    "username": "mock_bot", "can_join_groups": True,
                    "can_read_all_group_messages": True,
                    "supports_inline_queries": False,
                    "needs_inline_query_location": False,
                    "can_connect_to_business": False,
                    "supports_guest_queries": False,
                    "supports_join_request_queries": False,
                    "has_topics_enabled": False,
                    "allows_users_to_create_topics": False,
                    "has_topic_sidebar": False,
                    "can_manage_bots": False,
                    "has_main_web_app": False}}
            if method == "getchat":
                chat_id = payload.get("chat_id", CHAT_ID)
                return 200, {"ok": True, "result": {
                    "id": chat_id, "type": "supergroup", "title": "E2E synthetic",
                    "max_reaction_count": 3,
                    "accepted_gift_types": {"unlimited_gifts": True,
                                            "limited_gifts": True,
                                            "unique_gifts": True,
                                            "premium_subscription": True}}}
            if method == "getchatmember":
                return 200, {"ok": True, "result": {
                    "status": "member",
                    "user": {"id": payload.get("user_id", BOT_ID),
                             "is_bot": payload.get("user_id", BOT_ID) == BOT_ID,
                             "first_name": "Mock"}}}
            if method == "sendmessage":
                return 200, {"ok": True, "result": {
                    "message_id": 5000 + len(self.effects),
                    "date": int(time.time()),
                    "chat": {"id": payload.get("chat_id", CHAT_ID),
                             "type": "supergroup"}}}
            if method == "getfile":
                return 200, {"ok": True, "result": {
                    "file_id": payload.get("file_id", "fixture"),
                    "file_unique_id": "fixture-unique", "file_size": 0}}
            if method == "exportchatinvitelink":
                return 200, {"ok": True, "result": "https://t.me/+fixture"}
            if method == "getwebhookinfo":
                return 200, {"ok": True, "result": {
                    "url": "", "has_custom_certificate": False,
                    "pending_update_count": 0}}
            return 200, {"ok": True, "result": True}


def make_handler(mock):
    class Handler(BaseHTTPRequestHandler):
        # HTTP/1.0 close-per-request: simplest correct framing for reqwest.
        protocol_version = "HTTP/1.0"

        def log_message(self, *_args):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b"{}"
            try:
                payload = json.loads(body or b"{}")
            except json.JSONDecodeError:
                payload = {}
            method = self.path.rsplit("/", 1)[-1]
            if method.lower() != "getupdates":
                print(f"mock {self.command} {self.path} body={body[:200]!r}", file=sys.stderr, flush=True)
            status, data = mock.handle(method, payload)
            encoded = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            try:
                self.wfile.write(encoded)
            except (BrokenPipeError, ConnectionResetError):
                pass  # bot shut the long-poll down mid-response (SIGTERM)

        do_GET = do_POST

    return Handler


def build_config(workdir, chat_id=CHAT_ID):
    text = (REPO / "config" / "llm_profiles.toml.example").read_text()
    text = text.replace("-1001932061163", str(chat_id))
    text = text.replace("5939287960", str(USER_BASE + 1))
    text = text.replace('static_files_dir = "/opt/tg-ai-bot-teloxide/static"',
                        f'static_files_dir = "{workdir}/static"')
    text = re.sub(r'sqlite_path = "[^"]*"', f'sqlite_path = "{workdir}/spam.sqlite"', text)
    # Drop first-comment routes (the synthetic chat is not a discussion
    # target) and disable the feature block for this harness. Line-based
    # removal: route blocks contain '[' inside arrays, so a regex cut
    # would leave orphan lines behind.
    kept = []
    skipping = False
    for line in text.splitlines():
        if line.startswith("[[first_comment.routes]]"):
            skipping = True
            continue
        if skipping and line.startswith("["):
            skipping = False
        if not skipping:
            kept.append(line)
    text = "\n".join(kept) + "\n"
    text = text.replace("[first_comment]\nenabled = true", "[first_comment]\nenabled = false")
    text = text.replace("youtube_subtitles_enabled = true", "youtube_subtitles_enabled = false")
    # Enable the new-user audit so profile-refresh intents are really
    # recorded at ingest (otherwise the intent-age metric is vacuous).
    # With a [moderation] section present, Config derives
    # new_user_audit_enabled from moderation.enabled, not [runtime].
    text = text.replace("new_user_audit_enabled = false", "new_user_audit_enabled = true")
    text = text.replace("[moderation]\nenabled = false", "[moderation]\nenabled = true")
    # moderation.review_chat = "main" must be a review_destination chat.
    text = text.replace("moderation = true\n", "moderation = true\nreview_destination = true\n", 1)
    path = Path(workdir) / "llm_profiles.toml"
    path.write_text(text)
    return path


class McpStdioClient:
    """Minimal MCP stdio client: newline-delimited JSON-RPC 2.0.

    Bytes are buffered and split on b"\\n" before decoding, so a
    multi-byte UTF-8 character straddling a read chunk cannot be
    mangled. Server stderr goes to a temp file (never an unread
    pipe) so a chatty server cannot deadlock the harness.
    """

    def __init__(self, binary, env):
        self._stderr_file = tempfile.TemporaryFile(mode="w+")
        self.proc = subprocess.Popen(
            [binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=self._stderr_file, text=True, bufsize=1, env=env)
        self.next_id = 1
        self.buffer = b""
        self.exit_code = None

    def _send(self, message):
        self.proc.stdin.write(json.dumps(message) + "\n")
        self.proc.stdin.flush()

    def _stderr_tail(self):
        self._stderr_file.flush()
        self._stderr_file.seek(0)
        return self._stderr_file.read()[-800:]

    def _read_until_id(self, request_id, timeout_s=30):
        import select
        deadline = time.monotonic() + timeout_s
        fd = self.proc.stdout.fileno()
        while time.monotonic() < deadline:
            newline = self.buffer.find(b"\n")
            if newline >= 0:
                line, self.buffer = self.buffer[:newline], self.buffer[newline + 1:]
                if not line.strip():
                    continue
                message = json.loads(line.decode("utf-8"))
                if message.get("id") == request_id:
                    return message
                continue
            ready, _, _ = select.select([fd], [], [], 0.5)
            if ready:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                self.buffer += chunk
        raise TimeoutError(
            f"MCP response id={request_id} not received "
            f"(rc={self.proc.poll()}, stderr={self._stderr_tail().strip()[-400:]!r})")

    def request(self, method, params):
        request_id = self.next_id
        self.next_id += 1
        self._send({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        return self._read_until_id(request_id)

    def initialize(self):
        response = self.request("initialize", {
            "protocolVersion": "2024-11-05", "capabilities": {},
            "clientInfo": {"name": "e2e-mock-gate", "version": "1"}})
        if "result" not in response:
            raise RuntimeError(f"MCP initialize failed: {response}")
        self._send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def call_tool(self, name, arguments):
        response = self.request("tools/call", {"name": name, "arguments": arguments})
        if "error" in response:
            return {"_error": response["error"]}
        result = response.get("result", {})
        texts = [c.get("text", "") for c in result.get("content", []) if c.get("type") == "text"]
        parsed = None
        for text in texts:
            try:
                parsed = json.loads(text)
                break
            except json.JSONDecodeError:
                continue
        return {"is_error": bool(result.get("isError")), "texts": texts, "parsed": parsed}

    def close(self):
        try:
            if self.proc.stdin:
                try:
                    self.proc.stdin.close()
                except (BrokenPipeError, OSError):
                    pass
            self.exit_code = self.proc.wait(timeout=10)
        except Exception:
            try:
                self.proc.kill()
                self.exit_code = self.proc.wait(timeout=10)
            except Exception:
                self.exit_code = self.proc.poll()
        return self.exit_code


def mcp_require_rows(response):
    """Positive-read oracle: a successful tool result whose parsed
    payload is an object with a rows list. Anything else (rpc error,
    tool error, missing/shape-wrong rows) raises."""
    if response.get("_error") is not None:
        raise AssertionError(f"MCP rpc error returned as data: {response['_error']}")
    if response.get("is_error"):
        raise AssertionError(f"MCP tool error returned as data: {response.get('texts')}")
    parsed = response.get("parsed")
    if not isinstance(parsed, dict) or not isinstance(parsed.get("rows"), list):
        raise AssertionError(f"MCP result has no rows list: {response!r}")
    return parsed["rows"]


def mcp_require_scope_rejection(response):
    """Negative-read oracle: acceptance requires a structured error
    carrying the canonical scope phrase - either a JSON-RPC
    ``error.message`` or a tool result with ``is_error=true`` whose
    text blocks contain the phrase. A successful result that merely
    contains the phrase somewhere in its payload (e.g. row text)
    must NOT pass: scope enforcement has to be an error, not data."""
    phrase = "outside the configured instance scope"
    if response.get("_error") is not None:
        error = response["_error"]
        message = error.get("message", "") if isinstance(error, dict) else str(error)
        if phrase in message:
            return message
        raise AssertionError(f"expected scope rejection, got rpc error: {response!r}")
    if response.get("is_error"):
        joined = "\n".join(response.get("texts") or [])
        if phrase in joined:
            return joined
        raise AssertionError(f"expected scope rejection, got tool error: {response!r}")
    raise AssertionError(
        f"expected structured MCP error, got successful result: {response!r}")


def parse_manifest_scope(text):
    import tomllib
    scope = tomllib.loads(text)["scope"]
    return (scope["instance_id"], scope["discussion_chat_id"],
            scope.get("source_channel_id"))


def expected_scope_from_config(config_text):
    import tomllib
    data = tomllib.loads(config_text)
    discussion = data["chats"]["main"]["id"]
    source = None
    routes = (data.get("first_comment") or {}).get("routes") or []
    if routes:
        source = routes[0].get("source_channel_id")
    if source is None:
        source = (data.get("runtime") or {}).get("source_channel_id")
    if source == 0:
        source = None
    return (data["instance"]["id"], discussion, source)


def wait_for(predicate, timeout_s, interval=0.1):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return False


def count_messages(message_ids=None, db=DB, chat_id=CHAT_ID):
    where = f"where chat_id = {chat_id}"
    if message_ids:
        where += f" and message_id in ({','.join(str(m) for m in message_ids)})"
    return int(sql(f"select count(*) from telegram_messages {where}", db=db))


def run_selftest():
    """Oracle sensitivity checks: every assertion helper must reject
    malformed/error responses and accept well-formed ones. Runs
    without binaries or a database (CI gates on this)."""
    checks = []

    def expect(desc, fn, should_pass):
        try:
            fn()
            ok = True
        except Exception:
            ok = False
        passed = ok == should_pass
        checks.append(passed)
        print(f"selftest {'ok' if passed else 'FAIL'}: {desc} (passed={ok})")

    expect("positive rows accepted",
           lambda: mcp_require_rows({"parsed": {"rows": [{"a": 1}]}}), True)
    expect("tool error not accepted as rows",
           lambda: mcp_require_rows({"is_error": True, "texts": ["x"], "parsed": {"rows": []}}), False)
    expect("missing rows key rejected",
           lambda: mcp_require_rows({"parsed": {}}), False)
    expect("rpc error rejected",
           lambda: mcp_require_rows({"_error": {"message": "boom"}}), False)
    expect("scope phrase in tool error accepted",
           lambda: mcp_require_scope_rejection(
               {"is_error": True, "texts": ["outside the configured instance scope"]}), True)
    expect("scope phrase in rpc error.message accepted",
           lambda: mcp_require_scope_rejection(
               {"_error": {"code": -32600,
                           "message": "bad: outside the configured instance scope"}}), True)
    expect("unrelated error is not scope rejection",
           lambda: mcp_require_scope_rejection({"is_error": True, "texts": ["boom"]}), False)
    expect("ok empty rows is not scope rejection",
           lambda: mcp_require_scope_rejection({"parsed": {"rows": []}}), False)
    expect("phrase inside successful rows is not scope rejection",
           lambda: mcp_require_scope_rejection({
               "is_error": False,
               "texts": ['{"rows":[{"text":"outside the configured instance scope"}]}'],
               "parsed": {"rows": [{"text": "outside the configured instance scope"}]}}), False)
    expect("phrase in rpc error without structure still needs message",
           lambda: mcp_require_scope_rejection(
               {"_error": {"code": -32600, "message": "boom"},
                "texts": ["outside the configured instance scope"]}), False)

    def manifest_strict():
        scope = parse_manifest_scope(
            'version = 2\n[scope]\ninstance_id = "x"\ndiscussion_chat_id = -1002\n')
        assert scope == ("x", -1002, None), scope
    expect("manifest scope strict parse", manifest_strict, True)

    def manifest_missing_scope():
        parse_manifest_scope('version = 2\n')
    expect("manifest without scope rejected", manifest_missing_scope, False)

    def utf8_lines():
        data = "héllo😀\n".encode()
        buf = data[:3] + data[3:]
        line = buf.split(b"\n")[0].decode("utf-8")
        assert line == "héllo😀", line
    expect("utf8 split-buffer decode", utf8_lines, True)

    ok = all(checks)
    print(f"SELFTEST {'PASS' if ok else 'FAIL'} ({sum(checks)}/{len(checks)})")
    return 0 if ok else 1


def main():
    if "--selftest" in sys.argv:
        return run_selftest()
    if "--mock-serve" in sys.argv:
        index = sys.argv.index("--mock-serve")
        port = int(sys.argv[index + 1])
        server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(MockBotApi()))
        print(f"mock Bot API serving on 127.0.0.1:{port}", flush=True)
        server.serve_forever()
        return 0
    bot_binary = os.environ.get("E2E_BOT_BINARY") or str(REPO / "target/debug/tg_ai_bot_teloxide")
    migrate_binary = (os.environ.get("E2E_MIGRATE_BINARY")
                      or str(Path(bot_binary).with_name("migrate")))
    sibling = Path(bot_binary).parent
    provision_binary = os.environ.get("E2E_PROVISION_BINARY") or str(sibling / "provision_mcp_instance_scope")
    generate_binary = os.environ.get("E2E_GENERATE_MANIFEST_BINARY") or str(sibling / "generate_mcp_db_manifest")
    mcp_binary = os.environ.get("E2E_MCP_BINARY") or str(sibling / "chat_db_mcp")
    for path in (bot_binary, migrate_binary, provision_binary, generate_binary, mcp_binary):
        if not Path(path).is_file():
            print(f"missing binary: {path}", file=sys.stderr)
            return 2
    metrics = {}
    failures = []

    def gate(name, value, limit):
        metrics[name] = value
        ok = value <= limit
        print(f"metric {name}={value} limit={limit} {'PASS' if ok else 'FAIL'}")
        if not ok:
            failures.append(f"{name}={value} > {limit}")

    # Deliberately not auto-deleted: bot logs are the debugging evidence.
    # Default parent is the local artifacts dir when present (laptop),
    # else the system temp dir (CI).
    artifacts = Path("/home/chechulin/Projects/anatase-integration-artifacts")
    default_parent = str(artifacts) if artifacts.is_dir() else None
    workdir = tempfile.mkdtemp(
        prefix="anatase-e2e-mock-",
        dir=os.environ.get("E2E_TMPDIR", default_parent))
    print(f"workdir: {workdir}")
    Path(workdir, "static").mkdir(exist_ok=True)
    config_path = build_config(workdir)

    sql(f"drop database if exists {DB} with (force)", db="postgres")
    sql(f"create database {DB}", db="postgres")

    env = dict(pg_env())
    database_url = (f"postgres://{env['PGUSER']}:{env['PGPASSWORD']}"
                    f"@{env['PGHOST']}:{env['PGPORT']}/{DB}")
    common_env = {
        **env,
        "DATABASE_URL": database_url,
        "TELOXIDE_TOKEN": "123456:fixture",
        "LLM_PROFILES_PATH": str(config_path),
        "ANATASE_STARTUP_MIGRATION_MODE": "verify",
        "ANATASE_EXPECTED_DATABASE_NAME": DB,
        "CHAT_INVITE_URL": "https://t.me/+fixture",
        "GEMINI_API_KEY": "fixture", "OLLAMA_API_KEY": "fixture",
        "GROQ_API_KEY": "fixture", "CEREBROS_API_KEY": "fixture",
        "CEREBRAS_API_KEY": "fixture", "OPENROUTER_API_KEY": "fixture",
        "OPENAI_COMPAT_API_KEY": "fixture", "CLOUDFLARE_API_TOKEN": "fixture",
        "CLOUDFLARE_ACCOUNT_ID": "fixture",
        "RUST_LOG": "info",
        # The app's startup future overflows the default 2 MiB worker
        # stack (same reason scripts/test.sh sets this).
        "RUST_MIN_STACK": "8388608",
    }
    print("migrating scratch database with migrate binary (operator step)...")
    result = subprocess.run([migrate_binary], env=common_env,
                            capture_output=True, text=True, timeout=300)
    if result.returncode != 0:
        print(result.stdout[-2000:], result.stderr[-2000:], file=sys.stderr)
        return 1

    mock = MockBotApi()
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(mock))
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    common_env["TELOXIDE_API_URL"] = f"http://127.0.0.1:{port}/"
    print(f"mock Bot API on :{port}, bot binary {bot_binary}")

    log_path = Path(workdir) / "bot.log"

    def spawn_bot(tag, env=None, log_dir=None):
        log = open(Path(log_dir or workdir) / f"bot-{tag}.log", "w")
        started = time.monotonic()
        proc = subprocess.Popen([bot_binary], env=env or common_env,
                                stdout=log, stderr=subprocess.STDOUT)
        return proc, started, log

    def log_offset(tag):
        time.sleep(0.5)
        return Path(workdir, f"bot-{tag}.log").stat().st_size

    def error_lines_outside_windows():
        excluded = []
        for start, end in error_windows:
            excluded.append((start, end))
        total = 0
        text = Path(workdir, "bot-1.log").read_bytes()
        segments = []
        cursor = 0
        for start, end in sorted(excluded):
            segments.append(text[cursor:start])
            cursor = max(cursor, end)
        segments.append(text[cursor:])
        for segment in segments:
            total += segment.decode(errors="replace").count("ERROR")
        text2 = Path(workdir, "bot-2.log").read_bytes() if Path(workdir, "bot-2.log").exists() else b""
        total += text2.decode(errors="replace").count("ERROR")
        text3 = Path(workdir, "bot-3.log").read_bytes() if Path(workdir, "bot-3.log").exists() else b""
        total += text3.decode(errors="replace").count("ERROR")
        text4 = Path(workdir, "bot-4.log").read_bytes() if Path(workdir, "bot-4.log").exists() else b""
        total += text4.decode(errors="replace").count("ERROR")
        text_b = Path(workdir, "instance-b", "bot-b1.log").read_bytes() \
            if Path(workdir, "instance-b", "bot-b1.log").exists() else b""
        total += text_b.decode(errors="replace").count("ERROR")
        return total

    error_windows = []
    extra_servers = []
    second_procs = []
    proc = None
    try:
        proc, started, _ = spawn_bot("1")
        ready = wait_for(lambda: mock.get_updates_calls > 0 and proc.poll() is None, GATE["readiness_s"])
        gate("readiness_s", round(time.monotonic() - started, 3) if ready else 999.0,
             GATE["readiness_s"])
        if not ready:
            print(Path(workdir, "bot-1.log").read_text()[-4000:], file=sys.stderr)
            return 1

        # Ingest lag over a small batch.
        lags = []
        expected_ids = []
        for i in range(5):
            update_id, enqueued_at = mock.message_update(501 + i, USER_BASE + 10 + i,
                                                         f"e2e synthetic {i}")
            expected_ids.append(501 + i)
            seen = wait_for(lambda mid=501 + i: count_messages([mid]) == 1, 20)
            lag = round(time.monotonic() - enqueued_at, 3) if seen else 999.0
            lags.append(lag)
            print(f"  message {501+i} ingest lag={lag}s")
        gate("ingest_lag_max_s", max(lags), GATE["ingest_lag_max_s"])

        # 429 recovery: one synthetic 429 on getUpdates, then delivery.
        window_429_start = log_offset("1")
        with mock.lock:
            mock.fail_429_remaining = 1
        _, enqueued_at = mock.message_update(601, USER_BASE + 20, "after 429")
        recovered = wait_for(lambda: count_messages([601]) == 1, 30)
        error_windows.append((window_429_start, log_offset("1")))
        metrics["http429_served"] = mock.http429_served
        print(f"metric http429_served={mock.http429_served} recovered={recovered}")
        if not recovered:
            failures.append("429 recovery: message after 429 never ingested")

        # Burst drain: 100 messages enqueued at once must all ingest
        # (backlog drains) within the gate window.
        burst_ids = list(range(1001, 1101))
        burst_started = time.monotonic()
        for mid in burst_ids:
            mock.message_update(mid, USER_BASE + 50 + (mid % 20), "burst")
        burst_drained = wait_for(lambda: count_messages(burst_ids) == len(burst_ids), 90)
        burst_s = round(time.monotonic() - burst_started, 3) if burst_drained else 999.0
        metrics["burst_messages"] = len(burst_ids)
        gate("burst_drain_s", burst_s, GATE["burst_drain_s"])

        # Queue saturation, deterministically: hold the profile-
        # refresh consumers on the mock latch (getChat/getChatMember
        # calls park until released; the bot client's 17s request
        # timeout bounds how long a parked worker can stay parked)
        # while 300 messages from distinct users ingest. Within the
        # 150s drained envelope below, at most ~36 jobs can be
        # received by the 4 workers, so the bounded queue (256) MUST
        # overflow (capacity and worker count are pinned by the
        # harness config; a future bump fails this gate honestly).
        # The queue-full evidence is read only from the log slice
        # starting at this phase (an earlier phase's warning cannot
        # satisfy it) and only while the latch is still held. The
        # latch is released in finally no matter how this phase ends.
        saturation_ids = list(range(3001, 3301))
        saturation_users = [USER_BASE + 1000 + i for i in range(300)]

        def saturation_log_slice():
            data = Path(workdir, "bot-1.log").read_bytes()
            return data[saturation_log_start:].decode(errors="replace")

        saturation_log_start = log_offset("1")
        saturation_drained = False
        saturation_exact = False
        full_observed = False
        ingested_ids = []
        mock.refresh_latch.clear()
        saturation_started = time.monotonic()
        try:
            for mid in saturation_ids:
                mock.message_update(mid, USER_BASE + 1000 + (mid - 3001), "saturation")
            saturation_drained = wait_for(
                lambda: count_messages(saturation_ids) == len(saturation_ids), 150)
            ingested_text = sql(
                "select coalesce(array_agg(message_id order by message_id)::text, '{}') "
                f"from telegram_messages where chat_id = {CHAT_ID} "
                "and message_id between 3001 and 3300")
            ingested_ids = [int(v) for v in ingested_text.strip("{}").split(",") if v.strip()]
            saturation_exact = saturation_drained and ingested_ids == saturation_ids
            full_observed = wait_for(
                lambda: "bounded profile refresh queue is full" in saturation_log_slice()
                and not mock.refresh_latch.is_set(), 30)
        finally:
            mock.refresh_latch.set()
        saturation_s = (round(time.monotonic() - saturation_started, 3)
                        if saturation_drained else 999.0)
        metrics["saturation_messages"] = len(saturation_ids)
        metrics["saturation_drain_s"] = saturation_s
        metrics["saturation_ingested_exact"] = bool(saturation_exact)
        print(f"metric saturation_drain_s={saturation_s}")
        print(f"metric saturation_ingested_exact={bool(saturation_exact)}")
        if not saturation_exact:
            failures.append(
                f"saturation: ingested set mismatch ({len(ingested_ids)}/300 exact)")
        metrics["saturation_queue_full_observed"] = bool(full_observed)
        print(f"metric saturation_queue_full_observed={bool(full_observed)}")
        if not full_observed:
            failures.append("saturation: queue-full path never observed in bot log during held latch")
        intent_users_text = sql(
            "select coalesce(array_agg(telegram_user_id order by telegram_user_id)::text, '{}') "
            "from telegram_profile_refresh_intents "
            f"where telegram_user_id between {USER_BASE + 1000} and {USER_BASE + 1299}")
        intent_users = [int(v) for v in intent_users_text.strip("{}").split(",") if v.strip()]
        metrics["saturation_intents_recorded"] = len(intent_users)
        print(f"metric saturation_intents_recorded={len(intent_users)}")
        if intent_users != saturation_users:
            failures.append(
                f"saturation: intent user set mismatch ({len(intent_users)}/300 exact)")
        completed = wait_for(lambda: int(sql(
            "select count(*) from telegram_profile_refresh_intents "
            f"where telegram_user_id between {USER_BASE + 1000} and {USER_BASE + 1299} "
            "and completed_revision = revision")) == 300, 90)
        metrics["saturation_intents_completed"] = bool(completed)
        print(f"metric saturation_intents_completed={bool(completed)}")
        if not completed:
            failures.append("saturation: intents never completed after unblocking")

        # DB outage measurement (recorded, not gated: known #5 limit).
        container = os.environ.get("E2E_PG_CONTAINER", "tg-ai-bot-postgres-dev")
        outage_ingested = None
        if shutil.which("podman") is None:
            print("metric db_outage_update_recovered=skipped (no podman binary)")
        else:
            pause = subprocess.run(["podman", "pause", container], capture_output=True, text=True)
            if pause.returncode == 0:
                window_outage_start = log_offset("1")
                try:
                    mock.message_update(701, USER_BASE + 30, "during db outage")
                    time.sleep(6)
                finally:
                    subprocess.run(["podman", "unpause", container], capture_output=True)
                outage_ingested = wait_for(lambda: count_messages([701]) == 1, 15)
                error_windows.append((window_outage_start, log_offset("1")))
                print(f"metric db_outage_update_recovered={outage_ingested}")
            else:
                print(f"metric db_outage_update_recovered=skipped (podman pause unavailable: {pause.stderr.strip()[:120]})")
        metrics["db_outage_update_recovered"] = outage_ingested

        # Graceful stop + restart resume.
        stop_started = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=GATE["drain_sigterm_s"] + 5)
            drain_s = round(time.monotonic() - stop_started, 3)
            exited_gracefully = proc.returncode == 0
        except subprocess.TimeoutExpired:
            drain_s = 999.0
            exited_gracefully = False
            proc.kill()
        metrics["sigterm_exit_code"] = proc.returncode
        print(f"metric drain_sigterm_s={drain_s} exit={proc.returncode} graceful={exited_gracefully}")
        if drain_s > GATE["drain_sigterm_s"] or not exited_gracefully:
            failures.append(f"graceful stop: drain={drain_s}s exit={proc.returncode}")

        with mock.lock:
            calls_before_restart = mock.get_updates_calls
        proc2, started2, _ = spawn_bot("2")
        proc = proc2
        ready2 = wait_for(lambda: mock.get_updates_calls > calls_before_restart and proc2.poll() is None,
                          GATE["restart_readiness_s"])
        gate("restart_readiness_s", round(time.monotonic() - started2, 3) if ready2 else 999.0,
             GATE["restart_readiness_s"])
        mock.message_update(801, USER_BASE + 40, "after restart")
        restarted_ingest = wait_for(lambda: count_messages([801]) == 1, 20)
        if not restarted_ingest:
            failures.append("restart: post-restart message never ingested")

        # Duplicate delivery: Telegram redelivers an already-processed
        # update (offset unconfirmed at crash). The durable inbox must
        # turn it into a no-op: DB effects exactly once.
        with mock.lock:
            first_update = dict(mock.updates[0])
        before_redelivery = count_messages()
        mock.force_redeliver([first_update])
        time.sleep(3)
        after_redelivery = count_messages()
        metrics["messages_after_redelivery"] = after_redelivery
        print(f"metric messages_after_redelivery={after_redelivery} before={before_redelivery}")
        if after_redelivery != before_redelivery:
            failures.append(
                f"redelivery duplicated effects: {before_redelivery} -> {after_redelivery}")

        # Unclean crash (SIGKILL) + restart: inbox rows left pending
        # by the crash replay at startup; already-done rows are not
        # reprocessed. Assert totals are unchanged after respawn.
        proc.kill()
        proc.wait(timeout=10)
        with mock.lock:
            calls_before_respawn = mock.get_updates_calls
        proc3, started3, _ = spawn_bot("3")
        proc = proc3
        ready3 = wait_for(lambda: mock.get_updates_calls > calls_before_respawn and proc3.poll() is None,
                          GATE["restart_readiness_s"])
        metrics["crash_restart_ready"] = bool(ready3)
        print(f"metric crash_restart_ready={bool(ready3)}")
        if not ready3:
            failures.append("crash restart: bot never resumed polling")
        time.sleep(2)
        after_crash = count_messages()
        metrics["messages_after_crash_restart"] = after_crash
        print(f"metric messages_after_crash_restart={after_crash} before={before_redelivery}")
        if after_crash != before_redelivery:
            failures.append(f"crash restart changed message totals: {before_redelivery} -> {after_crash}")

        # Failed restart: a bot started against the wrong database
        # must exit nonzero fast (expected-DB binding), and the next
        # correct start must resume without loss or duplicates.
        before_failed_restart = count_messages()
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
        bad_env = {**common_env, "ANATASE_EXPECTED_DATABASE_NAME": "definitely_wrong_db"}
        bad_proc, _, _ = spawn_bot("failed", env=bad_env)
        bad_exited = wait_for(lambda: bad_proc.poll() is not None, 20)
        bad_rc = bad_proc.poll() if bad_exited else None
        metrics["failed_restart_exit_code"] = bad_rc
        print(f"metric failed_restart_exit_code={bad_rc}")
        failed_log = Path(workdir, "bot-failed.log").read_text(errors="replace")
        if "definitely_wrong_db" not in failed_log:
            failures.append("failed restart: wrong-DB bot exited without the expected-DB refusal")
        if not bad_exited or bad_rc == 0:
            failures.append(f"failed restart: wrong-DB bot did not exit nonzero (rc={bad_rc})")
            if bad_proc.poll() is None:
                bad_proc.kill()
        with mock.lock:
            calls_before_proc4 = mock.get_updates_calls
        proc4, started4, _ = spawn_bot("4")
        proc = proc4
        ready4 = wait_for(lambda: mock.get_updates_calls > calls_before_proc4 and proc4.poll() is None,
                          GATE["restart_readiness_s"])
        metrics["failed_restart_recovery_ready"] = bool(ready4)
        print(f"metric failed_restart_recovery_ready={bool(ready4)}")
        if not ready4:
            failures.append("failed restart recovery: bot never resumed polling")
        mock.message_update(901, USER_BASE + 70, "after failed restart")
        if not wait_for(lambda: count_messages([901]) == 1, 20):
            failures.append("failed restart recovery: post-recovery message never ingested")
        after_failed = count_messages()
        if after_failed != before_failed_restart + 1:
            failures.append(
                f"failed restart changed totals unexpectedly: {before_failed_restart} -> {after_failed}")

        # Second instance on its own database/mock: traffic must stay
        # isolated (A's message absent from B and vice versa).
        workdir_b = Path(workdir) / "instance-b"
        (workdir_b / "static").mkdir(parents=True, exist_ok=True)
        config_b = build_config(str(workdir_b), chat_id=CHAT_ID_B)
        sql(f"drop database if exists {DB_B} with (force)", db="postgres")
        sql(f"create database {DB_B}", db="postgres")
        env_b = {**common_env,
                 "DATABASE_URL": database_url.replace(f"/{DB}", f"/{DB_B}"),
                 "LLM_PROFILES_PATH": str(config_b),
                 "ANATASE_EXPECTED_DATABASE_NAME": DB_B}
        migrated_b = subprocess.run([migrate_binary], env=env_b,
                                    capture_output=True, text=True, timeout=300)
        if migrated_b.returncode != 0:
            failures.append(f"second instance migrate failed: {migrated_b.stderr.strip()[-300:]}")
        mock_b = MockBotApi()
        server_b = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(mock_b))
        extra_servers.append(server_b)
        threading.Thread(target=server_b.serve_forever, daemon=True).start()
        env_b["TELOXIDE_API_URL"] = f"http://127.0.0.1:{server_b.server_address[1]}/"
        proc_b, _, _ = spawn_bot("b1", env=env_b, log_dir=str(workdir_b))
        second_procs.append(proc_b)
        ready_b = wait_for(lambda: mock_b.get_updates_calls > 0 and proc_b.poll() is None,
                           GATE["restart_readiness_s"])
        metrics["second_instance_ready"] = bool(ready_b)
        print(f"metric second_instance_ready={bool(ready_b)}")
        if not ready_b:
            failures.append("second instance: bot never started polling")
        else:
            mock.message_update(2001, USER_BASE + 80, "for A only")
            mock_b.message_update(2002, USER_BASE + 81, "for B only", chat_id=CHAT_ID_B)
            in_a = wait_for(lambda: count_messages([2001]) == 1, 20)
            in_b = wait_for(lambda: count_messages([2002], db=DB_B, chat_id=CHAT_ID_B) == 1, 20)
            time.sleep(2)
            # Leak counters deliberately ignore chat_id: a row leaked
            # with the source chat id must still be caught.
            leaked_a = int(sql("select count(*) from telegram_messages where message_id = 2002"))
            leaked_b = int(sql("select count(*) from telegram_messages where message_id = 2001", db=DB_B))
            isolated = in_a and in_b and leaked_a == 0 and leaked_b == 0
            metrics["second_instance_isolation"] = bool(isolated)
            print(f"metric second_instance_isolation={bool(isolated)} in_a={in_a} in_b={in_b} leaked_a={leaked_a} leaked_b={leaked_b}")
            if not isolated:
                failures.append("second instance isolation violated")
            proc_b.send_signal(signal.SIGTERM)
            try:
                proc_b.wait(timeout=20)
                b_rc = proc_b.returncode
            except subprocess.TimeoutExpired:
                proc_b.kill()
                b_rc = None
            metrics["second_instance_exit_code"] = b_rc
            print(f"metric second_instance_exit_code={b_rc}")
            if b_rc != 0:
                failures.append(f"second instance graceful stop failed: rc={b_rc}")

        total = count_messages()
        distinct = int(sql(f"select count(distinct message_id) from telegram_messages where chat_id = {CHAT_ID}"))
        metrics["messages_total"] = total
        metrics["messages_distinct"] = distinct
        print(f"metric messages_total={total} distinct={distinct}")
        if total != distinct:
            failures.append(f"duplicates after restart: total={total} distinct={distinct}")

        # MCP phase: provision scope + generate manifest per DB, then
        # scoped read-only queries over stdio JSON-RPC. Cross-chat
        # queries must be scope-rejected; cross-DB rows invisible.
        def provision_and_manifest(db_url, cfg_path, manifest):
            env_op = {**pg_env(), "DATABASE_URL": db_url,
                      "LLM_PROFILES_PATH": str(cfg_path)}
            for binary, args in (
                (provision_binary, ["--confirm-scope-change"]),
                (generate_binary, [str(manifest)]),
            ):
                done = subprocess.run([binary, *args], env=env_op,
                                      capture_output=True, text=True, timeout=180)
                if done.returncode != 0:
                    tail = (done.stdout + done.stderr).strip()
                    if db_url in tail:
                        tail = tail.replace(db_url, "<database-url>")
                    raise RuntimeError(
                        f"{Path(binary).name} failed: {tail[-400:]}")

        def mcp_env(db_url, manifest, cfg_path):
            # Strict scope contract: tomllib-parse both the generated
            # manifest and the harness config it was generated from,
            # and require exact equality - no fallbacks for missing
            # mandatory scope fields.
            expected = expected_scope_from_config(Path(cfg_path).read_text())
            actual = parse_manifest_scope(Path(manifest).read_text())
            if actual != expected:
                raise AssertionError(
                    f"manifest scope {actual} != config scope {expected}")
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "ASK_DATABASE_URL": db_url,
                "MCP_MANIFEST": str(manifest),
                "MCP_INSTANCE_ID": expected[0],
                "MCP_DISCUSSION_CHAT_ID": str(expected[1]),
            }
            if expected[2] is not None:
                env["MCP_SOURCE_CHANNEL_ID"] = str(expected[2])
            return env

        def check_positive(resp):
            try:
                return mcp_require_rows(resp)
            except AssertionError:
                return None

        def check_scope_rejected(resp):
            try:
                mcp_require_scope_rejection(resp)
                return True
            except AssertionError:
                return False

        def mcp_select(client, table, columns, filters):
            return client.call_tool("db.select", {
                "table": table, "columns": columns, "filters": filters, "limit": 5})

        mcp_ok = True
        try:
            # Cross-DB probes with unambiguous DB isolation: plant a
            # marker row carrying the OTHER instance's allowed chat_id
            # ONLY in the other database (message 2003/chat A lives
            # solely in DB_B; message 2004/chat B solely in DB_A). A
            # scoped query for that chat+id against this instance's
            # MCP must return zero rows - anything else means the
            # client read across databases. (Querying the other
            # instance's own message instead would conflate chat
            # scope with DB isolation: a missing row proves neither.)
            sql(f"insert into telegram_messages (chat_id, message_id, text) values "
                f"({CHAT_ID}, 2003, 'cross-db-marker-only-in-b')", db=DB_B)
            sql(f"insert into telegram_messages (chat_id, message_id, text) values "
                f"({CHAT_ID_B}, 2004, 'cross-db-marker-only-in-a')")
            markers_planted = (
                int(sql("select count(*) from telegram_messages where message_id = 2003", db=DB_B)) == 1
                and int(sql("select count(*) from telegram_messages where message_id = 2003")) == 0
                and int(sql("select count(*) from telegram_messages where message_id = 2004")) == 1
                and int(sql("select count(*) from telegram_messages where message_id = 2004", db=DB_B)) == 0)
            metrics["mcp_cross_db_markers_planted"] = bool(markers_planted)
            print(f"metric mcp_cross_db_markers_planted={bool(markers_planted)}")
            mcp_ok = mcp_ok and bool(markers_planted)

            manifest_a = Path(workdir) / "mcp_manifest_a.toml"
            provision_and_manifest(database_url, config_path, manifest_a)
            client_a = McpStdioClient(mcp_binary, mcp_env(database_url, manifest_a, config_path))
            try:
                client_a.initialize()
                found = mcp_select(client_a, "telegram_messages",
                                   ["chat_id", "message_id", "text"],
                                   [{"column": "chat_id", "op": "eq", "value": CHAT_ID},
                                    {"column": "message_id", "op": "eq", "value": 2001}])
                rows_a = check_positive(found)
                a_ok = (rows_a is not None and len(rows_a) == 1
                        and rows_a[0].get("chat_id") == CHAT_ID
                        and rows_a[0].get("message_id") == 2001
                        and rows_a[0].get("text") == "for A only")
                metrics["mcp_a_scoped_read_ok"] = bool(a_ok)
                print(f"metric mcp_a_scoped_read_ok={bool(a_ok)} rows={0 if rows_a is None else len(rows_a)}")
                mcp_ok = mcp_ok and bool(a_ok)
                cross = mcp_select(client_a, "telegram_messages",
                                   ["chat_id", "message_id"],
                                   [{"column": "chat_id", "op": "eq", "value": CHAT_ID_B}])
                scope_rejected = check_scope_rejected(cross)
                metrics["mcp_cross_chat_scope_rejected"] = bool(scope_rejected)
                print(f"metric mcp_cross_chat_scope_rejected={bool(scope_rejected)}")
                mcp_ok = mcp_ok and bool(scope_rejected)
                leaked = mcp_select(client_a, "telegram_messages",
                                    ["chat_id", "message_id"],
                                    [{"column": "chat_id", "op": "eq", "value": CHAT_ID},
                                     {"column": "message_id", "op": "eq", "value": 2003}])
                # Cross-DB read must succeed as a query and return zero
                # rows; an errored query is a failure, not an empty read.
                leaked_rows = check_positive(leaked)
                leaked_ok = leaked_rows is not None and len(leaked_rows) == 0
                metrics["mcp_cross_db_rows_leaked"] = 0 if leaked_rows is None else len(leaked_rows)
                metrics["mcp_cross_db_read_ok"] = bool(leaked_ok)
                print(f"metric mcp_cross_db_rows_leaked={metrics['mcp_cross_db_rows_leaked']} ok={bool(leaked_ok)}")
                mcp_ok = mcp_ok and bool(leaked_ok)
            finally:
                client_a.close()

            manifest_b = Path(workdir) / "instance-b" / "mcp_manifest_b.toml"
            provision_and_manifest(env_b["DATABASE_URL"], config_b, manifest_b)
            client_b = McpStdioClient(mcp_binary, mcp_env(env_b["DATABASE_URL"], manifest_b, config_b))
            try:
                client_b.initialize()
                found_b = mcp_select(client_b, "telegram_messages",
                                     ["chat_id", "message_id", "text"],
                                     [{"column": "chat_id", "op": "eq", "value": CHAT_ID_B},
                                      {"column": "message_id", "op": "eq", "value": 2002}])
                rows_b = check_positive(found_b)
                b_ok = (rows_b is not None and len(rows_b) == 1
                        and rows_b[0].get("chat_id") == CHAT_ID_B
                        and rows_b[0].get("message_id") == 2002
                        and rows_b[0].get("text") == "for B only")
                metrics["mcp_b_scoped_read_ok"] = bool(b_ok)
                print(f"metric mcp_b_scoped_read_ok={bool(b_ok)}")
                mcp_ok = mcp_ok and bool(b_ok)
                cross_b = mcp_select(client_b, "telegram_messages",
                                     ["chat_id", "message_id"],
                                     [{"column": "chat_id", "op": "eq", "value": CHAT_ID}])
                scope_rejected_b = check_scope_rejected(cross_b)
                metrics["mcp_b_cross_chat_scope_rejected"] = bool(scope_rejected_b)
                print(f"metric mcp_b_cross_chat_scope_rejected={bool(scope_rejected_b)}")
                mcp_ok = mcp_ok and bool(scope_rejected_b)
                leaked_b = mcp_select(client_b, "telegram_messages",
                                      ["chat_id", "message_id"],
                                      [{"column": "chat_id", "op": "eq", "value": CHAT_ID_B},
                                       {"column": "message_id", "op": "eq", "value": 2004}])
                leaked_rows_b = check_positive(leaked_b)
                leaked_b_ok = leaked_rows_b is not None and len(leaked_rows_b) == 0
                metrics["mcp_b_cross_db_read_ok"] = bool(leaked_b_ok)
                print(f"metric mcp_b_cross_db_read_ok={bool(leaked_b_ok)}")
                mcp_ok = mcp_ok and bool(leaked_b_ok)
            finally:
                client_b.close()
            clients_ok = client_a.exit_code == 0 and client_b.exit_code == 0
            metrics["mcp_client_exit_codes_ok"] = bool(clients_ok)
            print(f"metric mcp_client_exit_codes_ok={bool(clients_ok)} a={client_a.exit_code} b={client_b.exit_code}")
            mcp_ok = mcp_ok and bool(clients_ok)
        except Exception as err:
            mcp_ok = False
            print(f"metric mcp_phase_error={err}", file=sys.stderr)
        metrics["mcp_phase_ok"] = bool(mcp_ok)
        if not mcp_ok:
            failures.append("MCP phase failed (see metrics above)")

        # Queue ages at snapshot. The intent metric is only meaningful
        # if intents were actually recorded (audit enabled above).
        intents_total = int(sql("select count(*) from telegram_profile_refresh_intents"))
        metrics["profile_refresh_intents_total"] = intents_total
        print(f"metric profile_refresh_intents_total={intents_total}")
        if intents_total == 0:
            failures.append("intent metric vacuous: no profile-refresh intents recorded")
        oldest_intent = sql("select coalesce(extract(epoch from now() - min(created_at)), 0)::int "
                            "from telegram_profile_refresh_intents where completed_revision is null")
        gate("oldest_pending_intent_age_s", float(oldest_intent), GATE["oldest_pending_intent_age_s"])
        pending_voice = sql("select count(*) from voice_transcription_jobs "
                            "where status in ('pending','retry_wait','processing')")
        metrics["pending_voice_jobs"] = int(pending_voice)
        print(f"metric pending_voice_jobs={pending_voice}")

        # Error lines outside the 429/outage windows are gated; the
        # 429 RetryAfter ERROR and outage acquire errors are expected
        # and excluded by the recorded windows.
        time.sleep(0.5)
        error_lines = error_lines_outside_windows()
        metrics["error_log_lines_outside_windows"] = error_lines
        print(f"metric error_log_lines_outside_windows={error_lines}")
        if error_lines > GATE["errors_outside_outage"]:
            failures.append(f"error log lines outside outage/429 windows: {error_lines}")
    finally:
        try:
            if proc is not None and proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                proc.wait(timeout=10)
        except Exception:
            try:
                if proc is not None:
                    proc.kill()
            except Exception:
                pass
        for extra in second_procs:
            try:
                if extra.poll() is None:
                    extra.send_signal(signal.SIGTERM)
                    extra.wait(timeout=10)
            except Exception:
                try:
                    extra.kill()
                except Exception:
                    pass
        for extra_server in extra_servers:
            try:
                extra_server.shutdown()
            except Exception:
                pass
        server.shutdown()
        print(f"bot logs kept in {workdir}")

    if not os.environ.get("E2E_KEEP_DB"):
        for scratch in (DB, DB_B):
            try:
                sql(f"drop database if exists {scratch} with (force)", db="postgres")
            except Exception as err:
                print(f"warning: scratch DB {scratch} cleanup failed: {err}", file=sys.stderr)

    print(json.dumps({"metrics": metrics, "failures": failures}, indent=2, sort_keys=True))
    out = os.environ.get("E2E_OUTPUT")
    if out:
        Path(out).write_text(json.dumps({"metrics": metrics, "failures": failures}, indent=2, sort_keys=True) + "\n")
    if failures:
        print("E2E GATE: FAIL", file=sys.stderr)
        return 1
    print("E2E GATE: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
