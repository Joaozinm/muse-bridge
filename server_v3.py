#!/usr/bin/env python3
"""Servidor de referencia da ponte v3 — ESQUELETO executavel, stdlib apenas.

O que este arquivo E: a prova de roteamento da v3. Ele liga o
SessionManager (bridge_v3_sessions), o dispatcher /pc/* (bridge_v3_pc)
e a pagina /transcript com seletor de sessao (bridge_v3_transcript)
num unico servidor HTTP, e pode rodar NESTA VM Linux com o backend
falso (BRIDGE_V3_FAKE_CLAUDE=1) para testar o roteamento de verdade.

O que este arquivo NAO E: o deploy de producao. O servidor vivo no PC
tem vigia de turno, politica de elicitation, checagem de login,
custo em delta e rotacao de JSONL maduros dentro do server.py v2.
Reescrever tudo isso aqui, do zero, criaria uma segunda ponte divergente.
O deploy de producao e a INTEGRACAO dos tres modulos no server.py v2,
passo a passo em V3-INTEGRATION.md. Este esqueleto existe para provar
o desenho e para testar sem Windows — nao para substituir a v2 no PC.

Uso (Linux, demonstracao):
  BRIDGE_V3_FAKE_CLAUDE=1 python3 server_v3.py /tmp/repo-demo 127.0.0.1
  curl http://127.0.0.1:8000/sessions
  curl -X POST http://127.0.0.1:8000/sessions -d '{"name":"mmorpg","repo":"/tmp/repo-demo"}'

Uso (Windows, backend real — so depois da integracao, ver MIGRATION-v3.md):
  python server_v3.py C:\\projects\\nootrieapp 100.95.155.26

Env: BRIDGE_PORT (8000), BRIDGE_DIR (~/.muse-bridge-v3),
     CLAUDE_EXE, BRIDGE_V3_FAKE_CLAUDE (1 = backend falso),
     BRIDGE_PC_INPUT_ENABLED (1, decisao 4 do Joao, 2026-12-08),
     BRIDGE_MAX_SESSIONS (4).
"""

import json
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from bridge_v3_sessions import (SessionManager, SessionError,
                                SubprocessClaudeBackend,
                                default_backend_factory)
from bridge_v3_pc import (PcConfig, PcContext, AuditLog,
                          handle_pc_request)
from bridge_v3_transcript import render_transcript_html

PORT = int(os.environ.get("BRIDGE_PORT", "8000"))
REPO_DIR = sys.argv[1] if len(sys.argv) > 1 else os.getcwd()
BIND_IP = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1"
BRIDGE_DIR = os.environ.get(
    "BRIDGE_DIR", os.path.expanduser("~/.muse-bridge-v3"))
MAX_SESSIONS = int(os.environ.get("BRIDGE_MAX_SESSIONS", "4"))
FAKE_CLAUDE = os.environ.get("BRIDGE_V3_FAKE_CLAUDE", "0") == "1"

os.makedirs(BRIDGE_DIR, exist_ok=True)

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass


def log(msg):
    line = "[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line, flush=True)


class FakeClaudeBackend:
    """Backend falso para testar o roteamento no Linux: abre um processo
    Python que responde a cada mensagem do usuario com um init (uma vez),
    um assistant e um result. Nada disto fala com o Claude de verdade."""

    SCRIPT = (
        "import sys, json\n"
        "print(json.dumps({'type':'system','subtype':'init',"
        "'session_id':'fake-v3-session','model':'fake'}), flush=True)\n"
        "for line in sys.stdin:\n"
        "    line=line.strip()\n"
        "    if not line: continue\n"
        "    try: obj=json.loads(line)\n"
        "    except ValueError: continue\n"
        "    if obj.get('type')=='user':\n"
        "        txt=((obj.get('message') or {}).get('content') or '')\n"
        "        print(json.dumps({'type':'assistant','message':{'role':'assistant',"
        "'content':[{'type':'text','text':'eco: '+str(txt)[:200]}]}}), flush=True)\n"
        "        print(json.dumps({'type':'result','subtype':'success',"
        "'is_error':False,'duration_ms':5,'total_cost_usd':0.01,"
        "'result':'ok: '+str(txt)[:200],'permission_denials':[]}), flush=True)\n"
    )

    def spawn(self, session, model, resume):
        return subprocess.Popen(
            [sys.executable, "-u", "-c", self.SCRIPT],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, cwd=session.repo, text=True,
            bufsize=1, encoding="utf-8", errors="replace")

    def write(self, proc, obj):
        try:
            if proc.poll() is not None:
                return False
            proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
            proc.stdin.flush()
            return True
        except (BrokenPipeError, OSError):
            return False

    def alive(self, proc):
        return proc is not None and proc.poll() is None

    def terminate(self, proc):
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
        except Exception:
            pass


def build_manager():
    if FAKE_CLAUDE:
        factory = lambda _name: FakeClaudeBackend()  # noqa: E731
    else:
        factory = default_backend_factory()
    return SessionManager(BRIDGE_DIR, factory, max_sessions=MAX_SESSIONS)


MANAGER = build_manager()
AUDIT = AuditLog(BRIDGE_DIR)


def build_pc_context():
    roots = [os.path.expanduser("~")]
    for session in MANAGER.list_sessions():
        if session["repo"] not in roots:
            roots.append(session["repo"])
    config = PcConfig(BRIDGE_DIR, roots=roots)
    return PcContext(config, AUDIT, manager=MANAGER)


class BridgeHTTPServer(ThreadingHTTPServer):
    """No Windows a porta ocupada tem que falhar o bind (um segundo
    processo nao pode escutar na mesma porta)."""
    allow_reuse_address = os.name != "nt"
    daemon_threads = True

    def server_bind(self):
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET,
                                   socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _html(self, html, code=200):
        body = html.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        try:
            n = int(self.headers.get("Content-Length", 0))
        except ValueError:
            n = 0
        try:
            return json.loads(self.rfile.read(n).decode("utf-8") or "{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            return {}

    # ---- rotas de sessao ----

    def _session_from_path(self, path):
        """'/sessions/{nome}/...' -> (nome, resto) ou (None, resto)."""
        parts = [p for p in path.split("/") if p]
        if len(parts) >= 2 and parts[0] == "sessions":
            return parts[1], "/" + "/".join(parts[2:])
        return None, path

    def _session_or_404(self, name):
        session = MANAGER.get(name)
        if session is None:
            self._json({"ok": False, "error": "sessao %r nao existe"
                        % (name or "default",)}, 404)
            return None
        return session

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)

        if u.path == "/health":
            return self._json({"ok": True, "version": "3-skeleton",
                               "sessions": MANAGER.names(),
                               "ts": time.time()})

        if u.path == "/sessions":
            return self._json({"ok": True,
                               "sessions": MANAGER.list_sessions()})

        if u.path == "/transcript":
            return self._html(render_transcript_html(
                MANAGER.list_sessions(), MANAGER.default_name))

        if u.path.startswith("/pc/"):
            ctx = build_pc_context()
            code, payload = handle_pc_request("GET", u.path, {}, q, ctx)
            return self._json(payload, code)

        name, rest = self._session_from_path(u.path)
        if name is not None or rest in ("/health", "/status", "/events",
                                        "/pending", "/turns", "/screenshot"):
            session = self._session_or_404(name)
            if session is None:
                return
            if rest in ("", "/status"):
                return self._json({"ok": True, **session.status_dict()})
            if rest == "/events":
                try:
                    since = int(q.get("since", ["0"])[0])
                except ValueError:
                    since = 0
                try:
                    timeout = min(float(q.get("timeout", ["25"])[0]), 60)
                except ValueError:
                    timeout = 25
                deadline = time.time() + timeout
                while True:
                    out, info = session.events_since(since)
                    if out or time.time() >= deadline:
                        break
                    time.sleep(0.4)
                return self._json({"events": out, **info})
            if rest == "/pending":
                return self._json({"pending": session.pending_snapshot()})
            if rest == "/turns":
                return self._json({"turns": session.turns})
            if rest == "/screenshot":
                ctx = build_pc_context()
                code, payload = handle_pc_request(
                    "GET", "/pc/screenshot", {}, q, ctx)
                if code != 200:
                    return self._json(payload, code)
                shot = payload["shots"][0]
                try:
                    with open(shot["path"], "rb") as f:
                        body = f.read()
                except OSError:
                    return self._json({"ok": False,
                                       "error": "screenshot ausente"}, 500)
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            return self._json({"error": "not found"}, 404)

        return self._json({"error": "not found"}, 404)

    def do_POST(self):
        u = urlparse(self.path)
        data = self._read_body()

        if u.path == "/sessions":
            try:
                session = MANAGER.create(data.get("name", ""),
                                         data.get("repo", ""),
                                         model=data.get("model"),
                                         resume=data.get("resume"))
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            return self._json({"ok": True, **session.status_dict()})

        if u.path.startswith("/pc/"):
            ctx = build_pc_context()
            code, payload = handle_pc_request("POST", u.path, data, {}, ctx)
            return self._json(payload, code)

        name, rest = self._session_from_path(u.path)
        # Endpoints legados sem id resolvem para a sessao default.
        session = self._session_or_404(name)
        if session is None:
            return
        if rest in ("", "/send"):
            text = data.get("text", "")
            if not text or not isinstance(text, str):
                return self._json({"ok": False, "error": "text vazio"}, 400)
            try:
                return self._json(MANAGER.send(session.name, text))
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 500)
        if rest == "/respond":
            rid = data.get("request_id", "")
            resp = data.get("response", {})
            if not rid or not isinstance(resp, dict):
                return self._json({"ok": False,
                                   "error": "request_id/response invalidos"},
                                  400)
            if session.respond_to_control(rid, resp):
                return self._json({"ok": True})
            return self._json({"ok": False,
                               "error": "falha ao escrever no claude"}, 500)
        if rest == "/interrupt":
            if session.interrupt("pedido via POST /interrupt"):
                return self._json({"ok": True, **session.status_dict()})
            return self._json({"ok": False,
                               "error": "falha ao escrever no claude"}, 500)
        if rest == "/restart":
            try:
                return self._json({"ok": True,
                                   **MANAGER.restart(session.name)})
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 500)
        if rest == "/switch-repo":
            try:
                return self._json({"ok": True, **MANAGER.switch_repo(
                    session.name, data.get("path", ""))})
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 400)
        return self._json({"error": "not found"}, 404)

    def do_DELETE(self):
        u = urlparse(self.path)
        parts = [p for p in u.path.split("/") if p]
        if len(parts) == 2 and parts[0] == "sessions":
            try:
                return self._json(MANAGER.delete(parts[1]))
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 404)
        return self._json({"error": "not found"}, 404)


def main():
    global REPO_DIR
    log("== ponte v3 (esqueleto de referencia; fake_claude=%s) ==" % FAKE_CLAUDE)
    MANAGER.ensure_default(REPO_DIR)
    deadline = time.time() + 90
    while True:
        try:
            srv = BridgeHTTPServer((BIND_IP, PORT), Handler)
            break
        except OSError as e:
            if time.time() >= deadline:
                log("!!! bind em %s:%d falhou (%s); saindo" % (BIND_IP, PORT, e))
                sys.exit(2)
            time.sleep(2)
    log("HTTP no ar em http://%s:%d (sessoes: %s)"
        % (BIND_IP, PORT, MANAGER.names()))
    log("Transcricao em http://%s:%d/transcript" % (BIND_IP, PORT))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("encerrando (Ctrl+C)")
    finally:
        MANAGER.terminate_all()


if __name__ == "__main__":
    main()
