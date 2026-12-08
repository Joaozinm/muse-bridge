#!/usr/bin/env python3
r"""Gerenciador de sessoes da ponte v3 — modulo NOVO, biblioteca padrao apenas.

Este modulo NAO e uma copia do server.py v2. Ele define a camada de
multi-sessao que a v3 acrescenta por cima da v2:

  * Cada sessao nomeada ("nootrie", "mmorpg", ...) tem seu proprio
    processo claude, seu proprio repo/cwd, seu proprio buffer de eventos
    com JSONL proprio, seus proprios control_requests pendentes e seu
    proprio historico de turnos.
  * O processo claude em si e operado por um "backend" injetado. O
    backend de producao (em server_v3.py) abre o CLI com stream-json;
    os testes injetam um backend falso. O gerenciador nunca importa o
    server.py v2: ele so conversa com o backend pela interface
    spawn(session, model, resume) / write(proc, obj) / alive(proc) /
    terminate(proc).
  * Os endpoints legados sem id (/send, /events, /status, ...) continuam
    funcionando e resolvem para a sessao "default", para nao quebrar a
    esteira do Nootrie.

Protocolo do Claude Code usado aqui (conhecimento publico do CLI):
NDJSON no stdout, um objeto JSON por linha; a Muse escreve objetos
{"type": "user", ...}, {"type": "control_response", ...} e
{"type": "control_request", ...} no stdin. Tipos de evento relevantes:
"system"/init (traz session_id e model), "assistant", "result",
"control_request", "control_cancel_request", "stream_event".

Uso:
  mgr = SessionManager(bridge_dir, backend_factory)
  mgr.ensure_default("/caminho/do/repo")
  s = mgr.create("mmorpg", r"C:\projects\mmorpg", model="claude-opus-5-5")
  mgr.send("mmorpg", "texto do brief")
"""

import json
import os
import re
import subprocess
import sys
import threading
import time

MAX_SESSIONS_DEFAULT = 4
MAX_EVENTS_DEFAULT = 5000
ROTATE_BYTES_DEFAULT = 200 * 1024 * 1024
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
REGISTRY_NAME = "sessions.json"
ROTATION_HOLD_NAME = "rotation-hold.json"


class SessionError(Exception):
    """Erro de validacao/operacao do gerenciador (vira 4xx no HTTP)."""


def validate_session_name(name):
    """-> nome normalizado ou levanta SessionError. So minusculas, digitos,
    '-' e '_'; comeca com letra ou digito; ate 32 caracteres."""
    if not isinstance(name, str) or not name:
        raise SessionError("nome de sessao ausente")
    name = name.strip().lower()
    if not NAME_RE.match(name):
        raise SessionError(
            "nome de sessao invalido: %r (use ate 32 caracteres: "
            "minusculas, digitos, '-' e '_')" % name)
    return name


class Session:
    """Uma sessao Claude: processo + repo + estado proprio.

    Todo o estado que na v2 era global (eventos, pendentes, turnos, custo,
    login, modelo) vive aqui, por sessao. O reader roda numa thread propria
    e alimenta o buffer desta sessao; nada vaza para as outras.
    """

    def __init__(self, name, repo, bridge_dir, model=None, backend=None,
                 max_events=MAX_EVENTS_DEFAULT,
                 rotate_bytes=ROTATE_BYTES_DEFAULT):
        self.name = name
        self.repo = os.path.abspath(repo)
        self.model = model
        self.session_id = None
        self.created_ts = time.time()
        self.backend = backend
        self.proc = None
        self.alive = False
        self.error = None
        self.max_events = max_events
        self._rotate_bytes = rotate_bytes

        # Estado por sessao (antes global na v2).
        self.events = []
        self.next_seq = 1
        # RLock: _record_result chama close_turn com o lock ja tomado.
        self._lock = threading.RLock()
        self._file_lock = threading.Lock()
        self.pending = {}
        self.pending_deadline = {}
        self.turns = []
        self.cur_turn = None
        self.last_brief = None
        self.last_event_ts = None
        self.tools_in_flight = {}
        self.bg_tasks = {}
        self.cost_base_last_total = None
        self.brief_n = 0
        self.login_state = {"status": "unknown", "expires_at": None,
                            "days_left": None, "logged_in": None,
                            "source": None, "checked_at": None, "error": None}

        self.dir = os.path.join(bridge_dir, "sessions", name)
        os.makedirs(self.dir, exist_ok=True)
        self.jsonl_path = os.path.join(self.dir, "events.jsonl")
        self.partial_path = os.path.join(self.dir, "events-partial.jsonl")
        self.state_path = os.path.join(self.dir, "state.json")
        self._file_size = {}
        self._hold_logged = set()
        self._reader_thread = None

    # ---------------- buffer de eventos + JSONL ----------------

    def _event_path(self, ev):
        return self.partial_path if ev.get("type") == "stream_event" \
            else self.jsonl_path

    def _rotated_name(self, path):
        base, ext = os.path.splitext(path)
        stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime())
        cand = "%s-%s%s" % (base, stamp, ext)
        i = 1
        while os.path.exists(cand):
            i += 1
            cand = "%s-%s-%d%s" % (base, stamp, i, ext)
        return cand

    def _maybe_rotate_locked(self, path, bridge_dir):
        size = self._file_size.get(path)
        if size is None:
            try:
                size = os.path.getsize(path)
            except OSError:
                size = 0
            self._file_size[path] = size
        if size <= self._rotate_bytes:
            return None
        hold = os.path.join(bridge_dir, ROTATION_HOLD_NAME)
        if os.path.exists(hold):
            if path not in self._hold_logged:
                self._hold_logged.add(path)
            return None
        dest = self._rotated_name(path)
        try:
            os.rename(path, dest)  # renomeia; nunca apaga
        except OSError:
            self._file_size[path] = 0
            return None
        self._file_size[path] = 0
        return dest

    def push_event(self, ev):
        """Guarda o evento na memoria e no JSONL desta sessao. -> seq."""
        with self._lock:
            ev["seq"] = self.next_seq
            ev["ts"] = time.time()
            self.next_seq += 1
            self.events.append(ev)
            if len(self.events) > self.max_events:
                del self.events[:len(self.events) - self.max_events]
        line = (json.dumps(ev, ensure_ascii=False) + "\n").encode("utf-8")
        path = self._event_path(ev)
        bridge_dir = os.path.dirname(os.path.dirname(self.dir))
        with self._file_lock:
            try:
                with open(path, "ab") as f:
                    f.write(line)
                if path in self._file_size:
                    self._file_size[path] += len(line)
                else:
                    self._file_size[path] = os.path.getsize(path)
                self._maybe_rotate_locked(path, bridge_dir)
            except OSError:
                pass
        return ev["seq"]

    def events_since(self, since):
        """-> (eventos com seq > since, info de lacuna)."""
        with self._lock:
            out = [e for e in self.events if e["seq"] > since]
            first = self.events[0]["seq"] if self.events else None
            last = self.next_seq - 1
        gap = first is not None and since + 1 < first
        return out, {"gap": gap, "first_seq": first, "last_seq": last}

    def pending_snapshot(self):
        with self._lock:
            return [dict(v) for v in self.pending.values()]

    # ---------------- turnos (resumo por brief) ----------------

    def open_turn(self, brief_seq, model, queued=False):
        """Abre um brief nesta sessao. Com queue=True e turno em voo, o
        brief atual ganha mais um result esperado."""
        with self._lock:
            if self.cur_turn is not None and queued:
                self.cur_turn["expected_results"] += 1
                return self.cur_turn
            self.brief_n += 1
            now = time.time()
            b = {"brief_id": self.brief_n, "brief_seq": brief_seq,
                 "started_ts": now, "model": model, "state": "running",
                 "expected_results": 1, "results": [], "reentries": 0,
                 "outcome": None, "reason": None, "closed_ts": None,
                 "duration_s": None, "cost_turn_usd": None,
                 "cost_session_usd": None, "cost_reason": None,
                 "interrupt_ts": None, "interrupt_outcome": None,
                 "seq": None, "ts": now, "session_id": self.session_id,
                 "subtype": None, "is_error": None,
                 "denials_reported": None, "permission_denials": None,
                 "denials_count": None}
            self.cur_turn = self.last_brief = b
            self.last_event_ts = now
            return b

    def close_turn(self, outcome, reason):
        """Fecha o brief em voo desta sessao. -> brief fechado ou None."""
        with self._lock:
            b = self.cur_turn
            if b is None:
                return None
            now = time.time()
            b.update(outcome=outcome, reason=reason, closed_ts=now,
                     state="fechado",
                     duration_s=round(now - b["started_ts"], 1))
            if not b["results"]:
                b["cost_turn_usd"] = None
                b["cost_reason"] = "sem result"
            if b not in self.turns:
                self.turns.append(b)
                del self.turns[:-20]
            self.cur_turn = None
            self.tools_in_flight.clear()
            self.bg_tasks.clear()
            return b

    # ---------------- entrada do stream do claude ----------------

    def _handle_line(self, line):
        """Uma linha NDJSON do stdout do claude desta sessao. Nunca levanta."""
        line = line.strip()
        if not line:
            return None
        try:
            ev = json.loads(line)
        except ValueError:
            return None
        if not isinstance(ev, dict):
            return None
        seq = self.push_event(ev)
        etype = ev.get("type")
        try:
            if etype == "system" and ev.get("subtype") == "init":
                self.session_id = ev.get("session_id") or self.session_id
                self.save_state()
            elif etype == "control_request":
                with self._lock:
                    self.pending[ev.get("request_id", "?")] = ev
            elif etype == "control_cancel_request":
                with self._lock:
                    self.pending.pop(ev.get("request_id"), None)
            elif etype == "result":
                self._record_result(ev, seq)
        except Exception:
            pass
        with self._lock:
            self.last_event_ts = time.time()
        return seq

    def _record_result(self, ev, seq):
        raw = ev.get("permission_denials")
        reported = isinstance(raw, list)
        turn = {"seq": seq, "ts": time.time(),
                "session_id": ev.get("session_id"),
                "subtype": ev.get("subtype"), "is_error": ev.get("is_error"),
                "denials_reported": reported,
                "permission_denials": raw if reported else None,
                "denials_count": len(raw) if reported else None,
                "duration_ms": ev.get("duration_ms"),
                "total_cost_usd": ev.get("total_cost_usd"),
                "result": (ev.get("result") or "")[:2000]}
        # Custo do turno em delta: total_cost_usd e acumulado por processo.
        total = ev.get("total_cost_usd")
        if isinstance(total, (int, float)) and not isinstance(total, bool):
            prev = self.cost_base_last_total
            if prev is None or total < prev - 1e-9:
                turn["cost_turn_usd"] = round(float(total), 6)
            else:
                turn["cost_turn_usd"] = round(float(total) - prev, 6)
            self.cost_base_last_total = total
        with self._lock:
            if self.cur_turn is not None:
                self.cur_turn["results"].append(turn)
                self.cur_turn["cost_turn_usd"] = turn.get("cost_turn_usd")
                self.cur_turn["seq"] = seq
                self.cur_turn["subtype"] = turn["subtype"]
                self.cur_turn["is_error"] = turn["is_error"]
                self.cur_turn["denials_reported"] = reported
                self.cur_turn["permission_denials"] = turn["permission_denials"]
                self.cur_turn["denials_count"] = turn["denials_count"]
                if len(self.cur_turn["results"]) >= \
                        self.cur_turn["expected_results"]:
                    self.close_turn("concluido",
                                    "result %s" % turn["subtype"])
            elif self.last_brief is not None and \
                    self.last_brief.get("state") == "fechado":
                # Reentrada do CLI sem /send: nao reabre brief aqui; o
                # registro fica no historico de turnos da sessao.
                pass
            if turn not in self.turns:
                self.turns.append(turn)
                del self.turns[:-20]
        return turn

    # ---------------- ciclo de vida do processo ----------------

    def start(self, resume=None):
        """Abre o processo claude desta sessao via backend e sobe o reader."""
        if self.backend is None:
            raise SessionError("sessao %s sem backend" % self.name)
        self.error = None
        self.cost_base_last_total = None
        self.proc = self.backend.spawn(self, self.model, resume)
        self.alive = True
        self._reader_thread = threading.Thread(target=self._reader_loop,
                                               daemon=True)
        self._reader_thread.start()
        self.save_state()
        return self.proc

    def _reader_loop(self):
        proc = self.proc
        try:
            stdout = getattr(proc, "stdout", None)
            if stdout is None:
                return
            for line in stdout:
                if proc is not self.proc:
                    break
                self._handle_line(line)
        except Exception:
            pass
        finally:
            self.alive = False

    def terminate(self):
        """Mata o processo desta sessao (se houver) e limpa pendentes."""
        with self._lock:
            self.pending.clear()
            self.pending_deadline.clear()
        proc, self.proc = self.proc, None
        self.alive = False
        if proc is not None and self.backend is not None:
            try:
                self.backend.terminate(proc)
            except Exception:
                pass
        if self.cur_turn is not None:
            self.close_turn("interrompido", "sessao reiniciada")

    def write(self, obj):
        """Escreve um objeto NDJSON no stdin do claude desta sessao."""
        if self.backend is None or self.proc is None:
            return False
        return self.backend.write(self.proc, obj)

    def send_user(self, text):
        return self.write({"type": "user",
                           "message": {"role": "user", "content": text}})

    def respond_to_control(self, request_id, response):
        ok = self.write({"type": "control_response",
                         "response": {"subtype": "success",
                                      "request_id": request_id,
                                      "response": response}})
        if ok:
            with self._lock:
                self.pending.pop(request_id, None)
                self.pending_deadline.pop(request_id, None)
        return ok

    def interrupt(self, reason):
        return self.write({"type": "control_request",
                           "request_id": "bridge-interrupt-%s-%d"
                           % (self.name, int(time.time())),
                           "request": {"subtype": "interrupt"}})

    # ---------------- estado persistente ----------------

    def save_state(self):
        data = {"repo": self.repo, "model": self.model,
                "session_id": self.session_id, "name": self.name,
                "updated_at": time.time()}
        tmp = self.state_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.state_path)
        except OSError:
            pass

    def load_state(self):
        try:
            with open(self.state_path, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    # ---------------- status ----------------

    def status_dict(self):
        with self._lock:
            return {"name": self.name, "repo": self.repo,
                    "model": self.model, "session_id": self.session_id,
                    "alive": self.alive and
                    (self.backend is None or self.proc is None or
                     self.backend.alive(self.proc)),
                    "created_ts": self.created_ts,
                    "events": len(self.events), "last_seq": self.next_seq - 1,
                    "pending": len(self.pending),
                    "turn_in_flight": self.cur_turn is not None,
                    "turn": (dict(self.cur_turn) if self.cur_turn else None),
                    "last_event_age_s":
                    (round(time.time() - self.last_event_ts, 1)
                     if self.last_event_ts else None),
                    "error": self.error}


class SessionManager:
    """Colecao de sessoes nomeadas + roteamento legado para a default."""

    def __init__(self, bridge_dir, backend_factory,
                 max_sessions=MAX_SESSIONS_DEFAULT,
                 default_name="default"):
        self.bridge_dir = bridge_dir
        self.backend_factory = backend_factory
        self.max_sessions = max_sessions
        self.default_name = default_name
        self._sessions = {}
        self._lock = threading.RLock()
        self.stopped = False  # parada de emergencia: nao abre sessao nova
        os.makedirs(bridge_dir, exist_ok=True)
        self.registry_path = os.path.join(bridge_dir, REGISTRY_NAME)

    # ---- criacao / acesso ----

    def create(self, name, repo, model=None, resume=None):
        """Cria a sessao e abre o processo. Levanta SessionError em erro."""
        name = validate_session_name(name)
        if self.stopped:
            raise SessionError("ponte em parada de emergencia; "
                               "limpe com POST /pc/emergency-stop "
                               '{"action": "clear"}')
        if not isinstance(repo, str) or not repo or not os.path.isdir(repo):
            raise SessionError("diretorio invalido: %r" % (repo,))
        with self._lock:
            if name in self._sessions:
                raise SessionError("sessao %r ja existe" % name)
            if len(self._sessions) >= self.max_sessions:
                raise SessionError("limite de %d sessoes simultaneas"
                                   % self.max_sessions)
            backend = self.backend_factory(name)
            session = Session(name, repo, self.bridge_dir, model=model,
                              backend=backend)
            try:
                session.start(resume=resume)
            except Exception as e:
                session.error = str(e)
                raise SessionError("falha ao abrir a sessao %r: %s"
                                   % (name, e))
            self._sessions[name] = session
            self._save_registry_locked()
            return session

    def get(self, name):
        """-> Session ou None. Nome vazio/ausente resolve para a default."""
        if not name:
            name = self.default_name
        try:
            name = validate_session_name(name)
        except SessionError:
            return None
        with self._lock:
            return self._sessions.get(name)

    def resolve(self, name):
        """-> Session ou levanta SessionError (para os endpoints)."""
        session = self.get(name)
        if session is None:
            raise SessionError("sessao %r nao existe"
                               % (name or self.default_name,))
        return session

    def ensure_default(self, repo, model=None):
        """Garante a sessao default (a que os endpoints legados usam)."""
        with self._lock:
            if self.default_name in self._sessions:
                return self._sessions[self.default_name]
        return self.create(self.default_name, repo, model=model)

    def list_sessions(self):
        with self._lock:
            return [s.status_dict() for s in self._sessions.values()]

    def names(self):
        with self._lock:
            return sorted(self._sessions.keys())

    # ---- operacoes por sessao ----

    def send(self, name, text, model=None):
        """Escreve o texto no claude da sessao e abre o brief. -> dict."""
        session = self.resolve(name)
        if not session.alive:
            raise SessionError("sessao %r morta" % session.name)
        with session._lock:
            after_seq = session.next_seq - 1
        if not session.send_user(text):
            raise SessionError("falha ao escrever no claude da sessao %r"
                               % session.name)
        user_seq = session.push_event(
            {"type": "user",
             "message": {"role": "user", "content": text}})
        brief = session.open_turn(user_seq, session.model)
        return {"ok": True, "session": session.name, "after_seq": after_seq,
                "brief_id": brief["brief_id"]}

    def restart(self, name, model=None, resume=None):
        """Reinicia so esta sessao; as outras continuam vivas."""
        session = self.resolve(name)
        if model is not None:
            session.model = model
        session.terminate()
        session.start(resume=resume or session.session_id)
        self._save_registry_locked()
        return session.status_dict()

    def switch_repo(self, name, path):
        """Troca o repo da sessao (reinicia o processo com o cwd novo)."""
        if not isinstance(path, str) or not path or not os.path.isdir(path):
            raise SessionError("diretorio invalido: %r" % (path,))
        session = self.resolve(name)
        session.repo = os.path.abspath(path)
        session.terminate()
        session.start(resume=None)
        session.save_state()
        self._save_registry_locked()
        return session.status_dict()

    def delete(self, name):
        """Mata a sessao e a remove do gerenciador. O JSONL fica no disco."""
        name = validate_session_name(name)
        with self._lock:
            session = self._sessions.pop(name, None)
            if session is None:
                raise SessionError("sessao %r nao existe" % name)
            self._save_registry_locked()
        session.terminate()
        return {"ok": True, "deleted": name}

    def terminate_all(self):
        """Mata todas as sessoes (parada de emergencia)."""
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            try:
                session.terminate()
            except Exception:
                pass
        return {"ok": True, "terminated": [s.name for s in sessions]}

    # ---- registro persistente ----

    def _save_registry_locked(self):
        data = {"sessions": [
            {"name": s.name, "repo": s.repo, "model": s.model,
             "session_id": s.session_id}
            for s in self._sessions.values()],
            "updated_at": time.time()}
        tmp = self.registry_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.registry_path)
        except OSError:
            pass

    def load_registry(self):
        """-> lista de {name, repo, model, session_id} do disco."""
        try:
            with open(self.registry_path, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            return []
        if not isinstance(data, dict):
            return []
        out = []
        for item in data.get("sessions", []):
            if isinstance(item, dict) and item.get("name") and item.get("repo"):
                out.append(item)
        return out


class SubprocessClaudeBackend:
    """Backend real: abre o CLI do Claude Code com stream-json.

    Os argumentos sao o protocolo do CLI (formato de entrada/saida
    stream-json, mensagens parciais, sem pedir permissao no terminal):
    quem roda e o proprio CLI, nao este modulo.
    """

    def __init__(self, claude_exe=None):
        self.claude_exe = claude_exe or os.environ.get(
            "CLAUDE_EXE", os.path.expanduser("~/.local/bin/claude.exe"))

    def spawn(self, session, model, resume):
        args = [self.claude_exe,
                "--output-format", "stream-json",
                "--input-format", "stream-json",
                "--verbose",
                "--include-partial-messages",
                "--dangerously-skip-permissions"]
        if resume:
            args += ["--resume", resume]
        if model:
            args += ["--model", model]
        err_path = os.path.join(session.dir, "claude-stderr.log")
        err_log = open(err_path, "a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=err_log, cwd=session.repo, text=True, bufsize=1,
                encoding="utf-8", errors="replace")
        finally:
            err_log.close()  # o filho herdou o handle; o pai nao precisa dele
        return proc

    def write(self, proc, obj):
        line = json.dumps(obj, ensure_ascii=False)
        try:
            if proc.poll() is not None:
                return False
            proc.stdin.write(line + "\n")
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
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
        except Exception:
            pass


def default_backend_factory(claude_exe=None):
    """-> factory(name) que devolve um SubprocessClaudeBackend novo."""
    def factory(_name):
        return SubprocessClaudeBackend(claude_exe=claude_exe)
    return factory
