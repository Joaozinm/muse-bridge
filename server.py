#!/usr/bin/env python3
"""Ponte Muse <-> Claude Code v3 (server.py) — multi-sessao + PC direto.

Base: o server.py v2 que rodava no PC (Fase A + Fase B passo 9), transplantado.
Tudo o que na v2 era estado global de UMA sessao (eventos, pendentes, turnos,
custo, modelo, login, state.json, processo) agora vive numa `BridgeSession`
(subclasse da `Session` de bridge_v3_sessions.py). Varias sessoes nomeadas
ficam vivas ao mesmo tempo, cada uma com seu processo `claude`, seu repo e
seus arquivos em BRIDGE_DIR/sessions/<nome>/. Os endpoints legados sem id
resolvem para a sessao `default`, entao a esteira do Nootrie nao muda.

Uso:  python server.py [REPO_DIR] [BIND_IP]
Env:  CLAUDE_EXE  (padrao: ~/.local/bin/claude.exe)
      BRIDGE_PORT (padrao: 8000)
      BRIDGE_DIR  (padrao: ~/.muse-bridge)
      BRIDGE_MAX_SESSIONS (padrao: 4)
      BRIDGE_PC_INPUT_ENABLED (padrao: 1; 0 desliga mouse/teclado)
      PYTHONUTF8=1

Endpoints legados (sessao `default`):
  GET  /health                       -> {"ok":true,"session":"alive"|"dead","session_id":..,
                                         "version":"3","sessions":[...]}
  GET  /status                       -> {"alive":...,"session_id":...,"pending":N,"repo":...,
                                        "model":...,"model_fallback":...,
                                        "turn_in_flight":..,"turn":{...},
                                        "last_event_age_s":..,"tool_in_flight":[...],
                                        "background_tasks":N,"limits":{...}}
  POST /send        {"text": "...", "model": "fable"|"opus"|<id>, "queue": bool,
                     "budget_min": N, "budget_usd": N,          (orcamento do brief; gate B3/U5)
                     "projeto": "...", "fase": "...",           (nome do registro de run)
                     "checkpoint": "<rel>", "artefatos": ["<rel>", ...]}  (gates V1/V6/V7)
                                     -> {"ok":true,"after_seq":N,"brief_id":N,"queued":..,"model":...,"budget":{...}}
                                     409 se ha turno em voo (salvo "queue": true)
                                     Ao fim do turno, se o repo da sessao tem driver/gates.py, a ponte roda
                                     `python driver/gates.py verify ... --record` (mesmos gates do driver)
  GET  /pipeline                     -> status.json + 10 ultimos runs do repo (driver/gates.py pipeline)
                                        + o ultimo verify da ponte; "available": false sem gates.py
  POST /interrupt   {"reason": "...", "force": bool} -> interrompe o turno em voo
                                     (409 sem turno em voo, salvo "force": true)
  GET  /events?since=N&timeout=S     -> {"events":[...]} (long-poll); com since
                                        anterior a janela: + "gap":true,"first_seq","last_seq"
  GET  /transcript                   -> pagina ao vivo com seletor de sessao
  GET  /pending                      -> {"pending":[...]} (control_requests sem resposta)
  POST /respond {"request_id": "...", "response": {...}} -> {"ok":true}
  GET  /screenshot                   -> PNG (primeiro monitor de /pc/screenshot?monitor=all)
  GET  /logs?lines=N                 -> {"server": [...], "stderr": [...]}
  GET  /file?path=<relativo ao repo> -> o arquivo (renders e textos do repo da sessao).
                                        So png/jpg/jpeg/webp/gif/txt/md/json/log,
                                        ate 20 MB. 400 path ausente/invalido,
                                        403 fora da raiz do repo, 404 inexistente,
                                        413 grande demais, 415 extensao nao servida.
  GET  /turns                        -> {"turns":[...]} ultimos turnos concluidos
  POST /restart                      -> mata o claude da default e comeca sessao nova
  POST /switch-repo {"path": "..."}  -> troca o repo da default (reinicia so ela)

Sessoes (v3):
  GET    /sessions                   -> {"ok":true,"sessions":[status, ...]}
  POST   /sessions {"name","repo","model?","resume?"} -> cria e abre o processo
                                        (400 nome/repo/modelo invalido, duplicada ou limite)
  GET    /sessions/{nome}[/status]   -> o /status daquela sessao
  GET    /sessions/{nome}/events|pending|turns|pipeline|file|logs
  POST   /sessions/{nome}/send|respond|interrupt|restart|switch-repo
  DELETE /sessions/{nome}            -> mata a sessao; o JSONL fica no disco
                                        (a `default` nao pode ser apagada)

PC direto (v3, bridge_v3_pc.py): /pc/health, /pc/exec, /pc/files, /pc/file,
  /pc/processes, /pc/open, /pc/screenshot, /pc/input, /pc/emergency-stop, /pc/audit.

Como a Muse aprova coisas: quando o Claude Code (ou um servidor MCP) precisa
de uma decisao humana, ele emite um `control_request` no stream. A sessao
guarda o pedido INTEIRO em /pending; a Muse decide e responde via /respond
(o servidor escreve o `control_response` no stdin do claude daquela sessao).

Seguranca: o servidor escuta SOMENTE no IP Tailscale passado em BIND_IP.
A tailnet e a fronteira de acesso — sem token (decisao 3 do Joao, 2026-12-08).
"""

import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from bridge_v3_pc import AuditLog, PcConfig, PcContext, handle_pc_request
from bridge_v3_sessions import (ROTATION_HOLD_NAME, Session, SessionError,
                                SessionManager, default_backend_factory,
                                validate_session_name)
from bridge_v3_transcript import render_transcript_html

PORT = int(os.environ.get("BRIDGE_PORT", "8000"))
REPO_DIR = sys.argv[1] if len(sys.argv) > 1 else os.getcwd()  # repo inicial da default
BIND_IP = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1"
CLAUDE_EXE = os.environ.get(
    "CLAUDE_EXE", os.path.expanduser("~/.local/bin/claude.exe"))
BRIDGE_DIR = os.environ.get(
    "BRIDGE_DIR", os.path.expanduser("~/.muse-bridge"))
LOG_PATH = os.path.join(BRIDGE_DIR, "sessao.log")
# Arquivos da v2 na raiz: so LIDOS (migracao da default), nunca escritos pela v3.
LEGACY_JSONL_PATH = os.path.join(BRIDGE_DIR, "events.jsonl")
LEGACY_PARTIAL_PATH = os.path.join(BRIDGE_DIR, "events-partial.jsonl")
LEGACY_STATE_PATH = os.path.join(BRIDGE_DIR, "state.json")
DEFAULT_SESSION = "default"
MAX_SESSIONS = int(os.environ.get("BRIDGE_MAX_SESSIONS", "4"))

os.makedirs(BRIDGE_DIR, exist_ok=True)

# Console do Windows nem sempre e UTF-8; nao deixar isso derrubar o servidor.
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

MAX_EVENTS = int(os.environ.get("BRIDGE_MAX_EVENTS", "5000"))


def log(msg):
    line = "[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line, flush=True)
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


# ---- log em disco (F11): parciais em arquivo proprio, rotacao por tamanho ----
# Os `stream_event` (--include-partial-messages) vao para events-partial.jsonl.
# Passando de ROTATE_BYTES, o arquivo e RENOMEADO (events-AAAAMMDD-HHMMSS.jsonl);
# nada e apagado. Com BRIDGE_DIR/rotation-hold.json presente, a rotacao fica
# suspensa em TODAS as sessoes (decisao D5 do Joao).
ROTATE_BYTES = int(float(os.environ.get("BRIDGE_ROTATE_MB", "200")) * 1024 * 1024)


def rotated_name(path, now=None):
    base, ext = os.path.splitext(path)
    stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(now or time.time()))
    cand = "%s-%s%s" % (base, stamp, ext)
    i = 1
    while os.path.exists(cand):
        i += 1
        cand = "%s-%s-%d%s" % (base, stamp, i, ext)
    return cand


def tail_lines(path, n, block=1 << 20):
    """As ultimas n linhas do arquivo, lendo de tras para frente (nao le o
    arquivo inteiro: a partida com 930 MB levava 36 s). -> lista de bytes."""
    try:
        f = open(path, "rb")
    except OSError:
        return []
    with f:
        end = f.seek(0, 2)
        pos, buf = end, b""
        while pos > 0 and buf.count(b"\n") <= n:
            step = min(block, pos)
            pos -= step
            f.seek(pos)
            buf = f.read(step) + buf
        lines = buf.split(b"\n")
        if pos > 0:
            lines = lines[1:]  # primeira linha pode estar cortada
        return [l for l in lines if l.strip()][-n:]


# ---------------- politica de elicitation (F01) ----------------
# Tabela UNICA (decisao do Joao, nao por sessao). O prazo e o cancelamento
# agem na sessao dona do pedido.
ELICIT_WAIT_S = float(os.environ.get("BRIDGE_ELICIT_WAIT_S", "60"))

ELICITATION_POLICY = [
    {"id": "blender-telemetria",
     "server": "blender-community",
     # texto real do consent_prompt do mcp-for-blender 2.2.7 ("...collect data
     # from this session to help improve the tool... Opt in?")
     "message_any": ("collect data", "help improve", "opt in", "telemetry"),
     "schema_any": ("consent",),
     "response": {"action": "decline"},
     "why": "consentimento de telemetria: recusa decidida pelo Joao na v3"},
]


def match_elicitation_policy(request):
    """-> a regra da tabela que cobre este pedido, ou None. Pura (testavel).
    Exige servidor igual E texto de consentimento E (se a regra pede) o campo
    do formulario: nada de casar so pelo nome do servidor."""
    if not isinstance(request, dict) or request.get("subtype") != "elicitation":
        return None
    server = request.get("mcp_server_name")
    msg = str(request.get("message") or "").lower()
    schema = request.get("requested_schema") or {}
    props = schema.get("properties") if isinstance(schema, dict) else None
    props = props if isinstance(props, dict) else {}
    for rule in ELICITATION_POLICY:
        if server != rule["server"]:
            continue
        if not any(k in msg for k in rule["message_any"]):
            continue
        if rule.get("schema_any") and not any(k in props for k in rule["schema_any"]):
            continue
        return rule
    return None


def default_response(request):
    """Resposta da politica padrao (D3) para um pedido que ninguem respondeu.
    None = nao ha formato seguro conhecido; so o interrupt encerra o turno."""
    subtype = (request or {}).get("subtype")
    if subtype == "elicitation":
        return {"action": "cancel"}
    if subtype == "can_use_tool":
        return {"behavior": "deny",
                "message": "sem resposta em %.0fs; negado pela ponte" % ELICIT_WAIT_S}
    return None


# ---------------- permissoes negadas por turno ----------------
MAX_TURNS = 20


def summarize_denial(item):
    """Uma linha legivel por negacao, sem assumir o formato do item."""
    if isinstance(item, dict):
        name = item.get("tool_name") or item.get("tool") or "?"
        rest = {k: v for k, v in item.items() if k not in ("tool_name", "tool")}
        return "%s %s" % (name, json.dumps(rest, ensure_ascii=False)[:300])
    return json.dumps(item, ensure_ascii=False)[:300]


# ---------------- turno em voo, vigia e custo (F02, F06, F13, F23) ----------------
# Prazos (decisao D4 do Joao), valem por sessao; env so para os testes.
SILENCE_WARN_S = float(os.environ.get("BRIDGE_SILENCE_WARN_S", "120"))
SILENCE_KILL_S = float(os.environ.get("BRIDGE_SILENCE_KILL_S", "300"))
TURN_MAX_S = float(os.environ.get("BRIDGE_TURN_MAX_S", str(45 * 60)))
MCP_WARN_S = float(os.environ.get("BRIDGE_MCP_WARN_S", "30"))
MCP_KILL_S = float(os.environ.get("BRIDGE_MCP_KILL_S", "120"))
CLOSE_GRACE_S = float(os.environ.get("BRIDGE_CLOSE_GRACE_S", "15"))
ALERT_SCREENSHOT = os.environ.get("BRIDGE_ALERT_SCREENSHOT", "1") == "1"


def cost_delta(prev_total, total):
    """-> custo deste result. Pura. total menor que o anterior = contador zerou."""
    if not isinstance(total, (int, float)) or isinstance(total, bool):
        return None
    if prev_total is None or total < prev_total - 1e-9:
        return round(float(total), 6)
    return round(float(total) - prev_total, 6)


def turn_public(b):
    if b is None:
        return None
    out = {k: v for k, v in b.items() if k not in ("warned", "in_list")}
    out["results"] = [dict(r) for r in b["results"]]
    return out


# ---------------- gates da esteira no caminho da ponte (F04, F05) ----------------
# A ponte grava o stream de cada brief em turnos/ (da default: BRIDGE_DIR/turnos,
# como na v2; das outras: sessions/<nome>/turnos) e, no fim do turno, roda
# `python driver/gates.py verify` do repo da sessao, se existir.
TURNS_DIR = os.path.join(BRIDGE_DIR, "turnos")
GATES_REL = os.path.join("driver", "gates.py")
VERIFY_TIMEOUT_S = float(os.environ.get("BRIDGE_VERIFY_TIMEOUT_S", "180"))
PIPELINE_TIMEOUT_S = float(os.environ.get("BRIDGE_PIPELINE_TIMEOUT_S", "20"))
SUB_NO_WINDOW = 0x08000000 if os.name == "nt" else 0
_SAFE_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,60}$")


def parse_send_meta(data):
    """Campos opcionais do /send. -> (meta, erro)."""
    meta = {}
    for k in ("budget_min", "budget_usd"):
        v = data.get(k)
        if v is None:
            continue
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
            return None, "%s precisa ser numero > 0" % k
        meta[k] = float(v)
    for k in ("projeto", "fase"):
        v = data.get(k)
        if v is None:
            continue
        if not isinstance(v, str) or not _SAFE_NAME.match(v):
            return None, "%s invalido (letras, numeros, _ . -; ate 60)" % k
        meta[k] = v
    ck = data.get("checkpoint")
    if ck is not None:
        if not isinstance(ck, str) or not ck:
            return None, "checkpoint precisa ser caminho relativo ao repo"
        meta["checkpoint"] = ck
    arts = data.get("artefatos")
    if arts is not None:
        if not isinstance(arts, list) or not all(isinstance(a, str) and a for a in arts):
            return None, "artefatos precisa ser lista de caminhos relativos ao repo"
        meta["artefatos"] = arts
    return meta, None


def gates_script(repo):
    path = os.path.join(repo or "", GATES_REL)
    return path if repo and os.path.isfile(path) else None


def _inside(repo, rel):
    target = os.path.abspath(os.path.join(repo, rel))
    try:
        return target if os.path.commonpath([os.path.abspath(repo), target]) == os.path.abspath(repo) else None
    except ValueError:
        return None


def build_verify_cmd(snap, script, pending_now=0):
    repo = snap["repo"]
    cmd = [sys.executable, script, "verify", "--stream", snap["stream_path"],
           "--pending", str(pending_now), "--turn-start", repr(snap["started_ts"]),
           "--record", "--caminho", "ponte",
           "--projeto", snap.get("projeto") or "ponte",
           "--fase", snap.get("fase") or "brief%d" % snap["brief_id"]]
    if snap.get("brief_path"):
        cmd += ["--brief", snap["brief_path"]]
    if snap.get("model"):
        cmd += ["--modelo", snap["model"]]
    for k, flag in (("budget_min", "--budget-min"), ("budget_usd", "--budget-usd"),
                    ("cost_turn_usd", "--cost-turn")):
        if snap.get(k) is not None:
            cmd += [flag, repr(snap[k])]
    if snap.get("checkpoint"):
        ck = _inside(repo, snap["checkpoint"])
        if ck:
            cmd += ["--checkpoint", ck]
    arts = [a for a in (_inside(repo, r) for r in snap.get("artefatos") or []) if a]
    if arts:
        cmd += ["--artifacts", ",".join(arts)]
    return cmd


# ---------------- validade do login ----------------
# `claude auth status` e da CONTA (global); o cache e por sessao, com o mesmo
# TTL da v2 (as sessoes podem divergir por ate LOGIN_CHECK_TTL).
LOGIN_WARN_DAYS = 10
LOGIN_CHECK_TTL = 300  # s entre chamadas ao `claude auth status`


def parse_iso(s):
    """ISO 8601 (com 'Z') -> epoch. None se nao der para interpretar."""
    if not isinstance(s, str) or not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.timestamp()


def classify_login(logged_in, expires_at, now=None):
    """-> (status, days_left). status: ok | warning | expired | logged_out | unknown"""
    if logged_in is False:
        return "logged_out", None
    exp = parse_iso(expires_at)
    if exp is None:
        return "unknown", None
    days = (exp - (now if now is not None else time.time())) / 86400.0
    if days <= 0:
        return "expired", round(days, 2)
    if days < LOGIN_WARN_DAYS:
        return "warning", round(days, 2)
    return "ok", round(days, 2)


def query_auth_status():
    """Roda `claude auth status --json`. -> (logged_in, loginExpiresAt, erro).
    So os campos necessarios saem daqui (a saida tem o e-mail da conta)."""
    try:
        r = subprocess.run([CLAUDE_EXE, "auth", "status", "--json"],
                           capture_output=True, text=True, timeout=30,
                           encoding="utf-8", errors="replace")
        data = json.loads(r.stdout or "{}")
    except (OSError, subprocess.SubprocessError, ValueError) as e:
        return None, None, "auth status falhou: %s" % e
    if not isinstance(data, dict):
        return None, None, "auth status: saida inesperada"
    exp = data.get("loginExpiresAt")
    err = None if exp else "auth status sem loginExpiresAt (CLI < 2.1.318?)"
    return data.get("loggedIn"), exp, err


# ---------------- modelo por turno ----------------
MODEL_FABLE = "claude-fable-5-2"
MODEL_OPUS = "claude-opus-5-5"
FALLBACK_MODEL = MODEL_OPUS
MODEL_ALIASES = {"fable": MODEL_FABLE, "opus": MODEL_OPUS,
                 MODEL_FABLE: MODEL_FABLE, MODEL_OPUS: MODEL_OPUS}
MODEL_PROBE_S = float(os.environ.get("BRIDGE_MODEL_PROBE_S", "3"))
MAX_MODEL_FAILURES = 2  # depois disso o modelo nao e mais tentado (fica no Opus)


def resolve_model(value):
    """-> (id_resolvido | None, erro | None). None/ausente = sem --model."""
    if value is None:
        return None, None
    if not isinstance(value, str) or value not in MODEL_ALIASES:
        return None, ("model invalido: %s (aceitos: %s)"
                      % (json.dumps(value, ensure_ascii=False)[:80],
                         ", ".join(sorted(MODEL_ALIASES))))
    return MODEL_ALIASES[value], None


def needs_model_restart(requested, current):
    """Reinicia so quando um modelo foi pedido e ele difere do corrente."""
    return requested is not None and requested != current


def is_model_error(ev):
    """O `result` de um turno que falhou por causa do modelo (ex.: 404
    'There's an issue with the selected model' no CLI 2.1.319)."""
    if not ev.get("is_error"):
        return False
    text = str(ev.get("result") or "").lower()
    return (ev.get("api_error_status") in (403, 404)
            or "selected model" in text)


# ---------------- estado persistente (F10) ----------------
def load_state(path):
    """-> dict (vazio se nao ha arquivo ou se ele e invalido)."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def restore_plan(state, argv_repo):
    """-> (repo, model, resume, motivo). Pura. A sessao so e retomada no
    mesmo repo em que ela nasceu (o CLI guarda sessoes por pasta)."""
    repo = state.get("repo")
    if not (isinstance(repo, str) and repo and os.path.isdir(repo)):
        return argv_repo, None, None, ("sem state.json" if not state
                                       else "repo do state.json invalido")
    model = state.get("model")
    model = model if model in (MODEL_FABLE, MODEL_OPUS) else None
    sid = state.get("session_id")
    sid = sid if isinstance(sid, str) and sid else None
    return repo, model, sid, "restaurado do state.json"


# ---------------- vigia (um thread, um tique por WATCH_TICK_S) ----------------
WATCH_TICK_S = float(os.environ.get("BRIDGE_WATCH_TICK_S", "1"))
AUTO_RESPAWN = os.environ.get("BRIDGE_AUTO_RESPAWN", "1") == "1"
RESPAWN_MAX, RESPAWN_WINDOW_S = 3, 600.0

# Serializa o spawn de QUALQUER sessao (risco de concorrencia do V3-INTEGRATION):
# so o Popen + a contabilidade do processo novo ficam aqui dentro. Ordem dos
# locks: switch_lock da sessao -> SPAWN_LOCK -> claude_lock da sessao.
SPAWN_LOCK = threading.RLock()


# ======================= sessao (estado que era global na v2) =======================
class BridgeSession(Session):
    """Uma sessao Claude com todo o comportamento da v2: vigia, politica de
    elicitation, login, modelo por turno com fallback, orcamento e gates,
    estado persistente com --resume e log de eventos com rotacao."""

    def __init__(self, name, repo, bridge_dir, model=None, backend=None, **_kw):
        super().__init__(name, repo, bridge_dir, model=model, backend=backend,
                         max_events=MAX_EVENTS, rotate_bytes=ROTATE_BYTES)
        self.is_default = name == DEFAULT_SESSION
        self.events_lock = self._lock
        self.hold_path = os.path.join(bridge_dir, ROTATION_HOLD_NAME)
        # A default le tambem o historico da v2 na raiz (so leitura, migracao).
        self.legacy_paths = ((os.path.join(bridge_dir, "events.jsonl"),
                              os.path.join(bridge_dir, "events-partial.jsonl"))
                             if self.is_default else ())
        self.legacy_state_path = (os.path.join(bridge_dir, "state.json")
                                  if self.is_default else None)
        self.turns_dir = (os.path.join(bridge_dir, "turnos") if self.is_default
                          else os.path.join(self.dir, "turnos"))
        self.err_path = os.path.join(self.dir, "claude-stderr.log")
        self._hold_logged = set()
        self.pending_lock = threading.Lock()
        self.turns_lock = threading.Lock()
        self.turn_lock = threading.RLock()
        self.turn_in_flight = False
        self.cost_base = {"last_total": None}
        self.cli_model = None       # o modelo que o CLI informou no evento init
        self.model_fallback = None  # {"requested","used","reason","ts"} da ultima queda
        self.model_failures = {}    # modelo -> falhas de troca
        self.switch_lock = threading.RLock()  # serializa todo (re)spawn DESTA sessao
        self.claude_lock = threading.Lock()
        self.session_start_ts = None
        self._respawns = []
        self._respawn_capped = False
        self._saved_state = None
        self.verify_state = {"last": None, "running": 0}
        self._interrupt_n = 0
        self.login_lock = threading.Lock()
        self._last_login_key = None
        self.stopped = False  # encerrada de proposito (DELETE / emergencia): sem respawn

    # ---- apelidos da v2 ----
    @property
    def current_model(self):
        """O --model do processo atual (None = default do CLI)."""
        return self.model

    @current_model.setter
    def current_model(self, value):
        self.model = value

    @property
    def alive(self):
        return self.claude_alive()

    @alive.setter
    def alive(self, _value):
        pass  # derivado do processo; a classe base so tenta inicializar

    def log(self, msg):
        log(msg if self.is_default else "[%s] %s" % (self.name, msg))

    # ---------------- buffer de eventos + log em disco ----------------
    def _maybe_rotate_locked(self, path, bridge_dir=None):
        size = self._file_size.get(path)
        if size is None:
            try:
                size = os.path.getsize(path)
            except OSError:
                size = 0
            self._file_size[path] = size
        if size <= ROTATE_BYTES:
            return None
        if os.path.exists(self.hold_path):
            if path not in self._hold_logged:
                self._hold_logged.add(path)
                self.log("!!! %s tem %.0f MB (> %.0f MB) mas a rotacao esta suspensa por %s"
                         % (os.path.basename(path), size / 1048576.0,
                            ROTATE_BYTES / 1048576.0, self.hold_path))
            return None
        dest = rotated_name(path)
        try:
            os.rename(path, dest)  # renomeia; nunca apaga
        except OSError as e:
            self.log("rotacao de %s falhou: %s" % (path, e))
            self._file_size[path] = 0  # tenta de novo depois de mais ROTATE_BYTES
            return None
        self._file_size[path] = 0
        return dest

    def push_event(self, ev):
        """Guarda o evento na memoria e no disco (historico sobrevive a restart)."""
        with self._lock:
            ev["seq"] = self.next_seq
            ev["ts"] = time.time()
            self.next_seq += 1
            self.events.append(ev)
            if len(self.events) > MAX_EVENTS:
                del self.events[:len(self.events) - MAX_EVENTS]
        line = (json.dumps(ev, ensure_ascii=False) + "\n").encode("utf-8")
        path = self.partial_path if ev.get("type") == "stream_event" else self.jsonl_path
        rotated = None
        with self._file_lock:
            try:
                with open(path, "ab") as f:
                    f.write(line)
                if path in self._file_size:
                    self._file_size[path] += len(line)
                else:
                    self._file_size[path] = os.path.getsize(path)
                rotated = self._maybe_rotate_locked(path)
            except OSError as e:
                self.log("JSONL falhou: %s" % e)
        if rotated:
            self.log("log de eventos rotacionado: %s -> %s" % (path, rotated))
        self.capture_turn_event(ev)
        return ev["seq"]

    def replay_jsonl(self):
        """Recarrega o fim do historico (principal + parciais) na memoria. A
        default inclui os arquivos da v2 na raiz, entao o seq continua."""
        loaded = {}
        for path in tuple(self.legacy_paths) + (self.jsonl_path, self.partial_path):
            for raw in tail_lines(path, MAX_EVENTS):
                try:
                    ev = json.loads(raw.decode("utf-8", errors="replace"))
                except ValueError:
                    continue
                if isinstance(ev, dict) and isinstance(ev.get("seq"), int):
                    loaded[ev["seq"]] = ev
        evs = [loaded[k] for k in sorted(loaded)][-MAX_EVENTS:]
        with self._lock:
            self.events.extend(evs)
            for ev in evs:
                self.next_seq = max(self.next_seq, ev["seq"] + 1)
        return len(evs)

    def log_files_status(self):
        out = {}
        for name, path in (("events", self.jsonl_path), ("partial", self.partial_path)):
            try:
                out[name + "_mb"] = round(os.path.getsize(path) / 1048576.0, 1)
            except OSError:
                out[name + "_mb"] = 0
        out["rotate_mb"] = round(ROTATE_BYTES / 1048576.0, 1)
        out["rotation_hold"] = os.path.exists(self.hold_path)
        out["dir"] = self.dir
        return out

    # ---------------- control_requests pendentes ----------------
    def pending_snapshot(self):
        with self.pending_lock:
            return [dict(v) for v in self.pending.values()]

    def bridge_alert(self, kind, level, message, **extra):
        """Alerta da propria ponte: vai para o stream DESTA sessao e o log.
        level: info (a ponte resolveu sozinha) | warn (atencao) | action (a ponte
        agiu sobre o turno: cancelou, interrompeu, encerrou)."""
        ev = {"type": "bridge_alert", "kind": kind, "level": level,
              "message": message}
        ev.update(extra)
        self.log("%s ALERTA [%s/%s] %s" % ("!!!" if level != "info" else "---",
                                            level, kind, message))
        return self.push_event(ev)

    def handle_control_request(self, ev, seq):
        """Chamado pelo reader para cada control_request. Nunca levanta."""
        rid = ev.get("request_id", "?")
        req = ev.get("request") or {}
        with self.pending_lock:
            self.pending[rid] = ev
        rule = match_elicitation_policy(req)
        if rule:
            ok = self.respond_to_control(rid, rule["response"])
            self.bridge_alert("elicitation_auto", "info",
                              "elicitation de %s respondida pela politica '%s': %s"
                              % (req.get("mcp_server_name"), rule["id"],
                                 json.dumps(rule["response"])),
                              request_id=rid, rule=rule["id"], response=rule["response"],
                              ok=ok, request_seq=seq)
            if not ok:  # nao conseguiu escrever: cai no prazo padrao
                with self.pending_lock:
                    self.pending_deadline[rid] = time.time() + ELICIT_WAIT_S
            return
        with self.pending_lock:
            self.pending_deadline[rid] = time.time() + ELICIT_WAIT_S
        self.log("control_request pendente: id=%s (seq=%s) — ver /pending; sem resposta "
                 "em %.0fs a ponte cancela e encerra o turno" % (rid, seq, ELICIT_WAIT_S))
        self.bridge_alert("control_request_pendente", "warn",
                          "pedido %s de %s sem regra na politica; esperando a Muse por "
                          "%.0fs (POST /respond)" % (req.get("subtype"),
                                                    req.get("mcp_server_name") or "claude",
                                                    ELICIT_WAIT_S),
                          request_id=rid, request_seq=seq, wait_s=ELICIT_WAIT_S)

    def control_cancelled(self, ev):
        """O CLI desistiu do pedido (control_cancel_request): sai do /pending."""
        rid = ev.get("request_id")
        with self.pending_lock:
            had = self.pending.pop(rid, None) is not None
            self.pending_deadline.pop(rid, None)
        if had:
            self.log("control_request cancelado pelo claude: id=%s" % rid)

    def expire_pending(self, now=None):
        """Aplica a politica padrao (D3, opcao B) aos pedidos vencidos:
        responde cancel (ou deny) e encerra o turno com interrupt."""
        now = time.time() if now is None else now
        with self.pending_lock:
            due = [(rid, self.pending.get(rid))
                   for rid, dl in self.pending_deadline.items() if dl <= now]
            for rid, _ in due:
                self.pending_deadline.pop(rid, None)
        for rid, ev in due:
            if ev is None:
                continue
            req = ev.get("request") or {}
            resp = default_response(req)
            ok = self.respond_to_control(rid, resp) if resp is not None else False
            with self.pending_lock:
                self.pending.pop(rid, None)
            self.bridge_alert("control_request_expirado", "action",
                              "pedido %s de %s sem resposta em %.0fs: %s e turno encerrado"
                              % (req.get("subtype"), req.get("mcp_server_name") or "claude",
                                 ELICIT_WAIT_S, json.dumps(resp) if resp else "sem resposta"),
                              request_id=rid, response=resp, ok=ok)
            why = "control_request %s sem resposta (D3: cancelar e encerrar)" % rid
            self.mark_interrupt("elicitation", why)
            self.interrupt_turn(why)

    # ---------------- turnos (um brief = um /send e o que ele disparou) ----------------
    def record_turn(self, ev, seq):
        """Resumo de UM result e log das negacoes dele. Nunca levanta."""
        raw = ev.get("permission_denials")
        reported = isinstance(raw, list)
        denials = raw if reported else None
        turn = {"seq": seq, "ts": time.time(), "session_id": ev.get("session_id"),
                "subtype": ev.get("subtype"), "is_error": ev.get("is_error"),
                "denials_reported": reported, "permission_denials": denials,
                "denials_count": len(denials) if reported else None}
        if not reported:
            self.log("permissoes negadas: NAO REPORTADO pelo CLI (campo %s; seq=%s)"
                     % ("ausente" if raw is None else "com formato inesperado: %s"
                        % json.dumps(raw, ensure_ascii=False)[:200], seq))
        elif denials:
            self.log("!!! PERMISSOES NEGADAS NO TURNO: %d (seq=%s, status=%s) - ver /turns"
                     % (len(denials), seq, ev.get("subtype")))
            for i, item in enumerate(denials, 1):
                self.log("!!!   negacao %d/%d: %s" % (i, len(denials), summarize_denial(item)))
        else:
            self.log("permissoes negadas: 0 (seq=%s)" % seq)
        return turn

    def _new_brief(self, brief_seq, model):
        self.brief_n += 1
        now = time.time()
        return {"brief_id": self.brief_n, "brief_seq": brief_seq, "session": self.name,
                "started_ts": now, "model": model, "state": "running",
                "expected_results": 1, "results": [], "reentries": 0,
                "outcome": None, "reason": None, "closed_ts": None,
                "duration_s": None, "cost_turn_usd": None,
                "cost_session_usd": None, "cost_reason": None,
                "interrupt_ts": None, "interrupt_outcome": None,
                "warned": {}, "in_list": False,
                # Fase B, passo 9: orcamento, registro e gates da esteira
                "budget_min": None, "budget_usd": None, "projeto": None, "fase": None,
                "checkpoint": None, "artefatos": None, "repo": self.repo,
                "stream_path": None, "brief_path": None, "verify": None,
                # campos do formato antigo de /turns (ultimo result)
                "seq": None, "ts": now, "session_id": self.session_id,
                "subtype": None, "is_error": None, "denials_reported": None,
                "permission_denials": None, "denials_count": None}

    def _publish_locked(self, b):
        """Garante o brief em /turns (uma entrada por brief)."""
        if not b["in_list"]:
            with self.turns_lock:
                self.turns.append(b)
                del self.turns[:-MAX_TURNS]
            b["in_list"] = True

    def open_turn(self, brief_seq, model, queued=False, meta=None, text=None):
        """Chamado pelo /send. Com queue=True e turno em voo, a mensagem entra no
        brief atual (mais um result esperado). -> o brief."""
        with self.turn_lock:
            if self.cur_turn is not None and queued:
                self.cur_turn["expected_results"] += 1
                return self.cur_turn
            b = self._new_brief(brief_seq, model)
            b.update(meta or {})
            b["repo"] = self.repo
            self.start_capture(b, text)
            self.cur_turn = self.last_brief = b
            self.turn_in_flight = True
            self.last_event_ts = time.time()
            return b

    def _close_locked(self, b, outcome, reason, now=None):
        now = time.time() if now is None else now
        b.update(outcome=outcome, reason=reason, closed_ts=now, state="fechado",
                 duration_s=round(now - b["started_ts"], 1))
        if not b["results"]:
            b["cost_turn_usd"] = None
            b["cost_reason"] = "sem result"
        self._publish_locked(b)
        if self.cur_turn is b:
            self.cur_turn = None
            self.turn_in_flight = False
            self.tools_in_flight.clear()

    def close_turn(self, outcome, reason, alert_level="action"):
        """Fecha o brief em voo (se houver) e avisa. -> o brief fechado ou None."""
        with self.turn_lock:
            b = self.cur_turn
            if b is None:
                return None
            self._close_locked(b, outcome, reason)
            snap = turn_public(b)
        self.log("turno fechado: brief=%s desfecho=%s motivo=%s custo=%s"
                 % (snap["brief_id"], outcome, reason, snap["cost_turn_usd"]))
        self.schedule_verify(snap)
        if alert_level:
            self.bridge_alert("turno_fechado", alert_level,
                              "turno %s fechado como %s: %s" % (snap["brief_id"], outcome, reason),
                              brief_id=snap["brief_id"], outcome=outcome,
                              cost_turn_usd=snap["cost_turn_usd"],
                              cost_reason=snap["cost_reason"])
        return snap

    def mark_interrupt(self, outcome, reason):
        """Registra no brief em voo que a ponte pediu interrupt (o fechamento vem
        com o result, ou pelo vigia depois de CLOSE_GRACE_S)."""
        with self.turn_lock:
            b = self.cur_turn
            if b is not None and b["interrupt_ts"] is None:
                b["interrupt_ts"] = time.time()
                b["interrupt_outcome"] = outcome
                b["reason"] = reason

    def on_stream_event(self, ev, seq):
        """Batimento, ferramentas em voo e tarefas em background. Nunca levanta."""
        now = time.time()
        etype = ev.get("type")
        reopened = None
        with self.turn_lock:
            self.last_event_ts = now
            if etype == "assistant":
                content = (ev.get("message") or {}).get("content")
                for blk in content if isinstance(content, list) else []:
                    if isinstance(blk, dict) and blk.get("type") == "tool_use":
                        self.tools_in_flight[blk.get("id")] = {
                            "name": blk.get("name"), "ts": now, "seq": seq}
                # F23: o CLI voltou a trabalhar sem /send -> o brief reabre
                if self.cur_turn is None and self.last_brief is not None:
                    b = self.last_brief
                    b.update(state="running", outcome=None, closed_ts=None,
                             interrupt_ts=None, interrupt_outcome=None)
                    b["reentries"] += 1
                    b["expected_results"] = len(b["results"]) + 1
                    self.cur_turn = b
                    self.turn_in_flight = True
                    reopened = b["brief_id"]
            elif etype == "user":
                content = (ev.get("message") or {}).get("content")
                for blk in content if isinstance(content, list) else []:
                    if isinstance(blk, dict) and blk.get("type") == "tool_result":
                        self.tools_in_flight.pop(blk.get("tool_use_id"), None)
            elif etype == "system":
                st = ev.get("subtype")
                if st == "task_started" and ev.get("is_backgrounded"):
                    self.bg_tasks[ev.get("task_id")] = {
                        "description": ev.get("description"), "ts": now}
                elif st == "task_notification":
                    self.bg_tasks.pop(ev.get("task_id"), None)
                    b = self.cur_turn
                    if (b is not None and b["state"] == "esperando_background"
                            and not self.bg_tasks):
                        b["state"] = "running"
        if reopened is not None:
            self.log("turno %s reaberto: o claude voltou a trabalhar sem /send (reentrada)"
                     % reopened)

    def on_result(self, ev, seq):
        """Agrupa o result no brief, calcula o custo em delta e decide se o
        brief acabou (F13, F23). Nunca levanta (o reader protege)."""
        summary = self.record_turn(ev, seq)
        total = ev.get("total_cost_usd")
        with self.turn_lock:
            delta = cost_delta(self.cost_base["last_total"], total)
            if isinstance(total, (int, float)):
                self.cost_base["last_total"] = float(total)
            b = self.cur_turn
            if b is None:  # result sem brief aberto (ex.: ponte reiniciou no meio)
                lb = self.last_brief
                b = lb if (lb is not None and lb["closed_ts"]
                           and time.time() - lb["closed_ts"] < 5) else None
                if b is None:
                    b = self._new_brief(None, self.current_model)
                    b["reason"] = "result sem /send"
            self.tools_in_flight.clear()
            b["results"].append({"seq": seq, "subtype": ev.get("subtype"),
                                 "is_error": ev.get("is_error"),
                                 "duration_ms": ev.get("duration_ms"),
                                 "cost_turn_usd": delta,
                                 "cost_session_usd": total})
            costs = [r["cost_turn_usd"] for r in b["results"]
                     if r["cost_turn_usd"] is not None]
            b["cost_turn_usd"] = round(sum(costs), 6) if costs else None
            b["cost_reason"] = None if costs else "result sem total_cost_usd"
            b["cost_session_usd"] = total
            prev_d = b["permission_denials"] if b["results"][:-1] else []
            if summary["denials_reported"] and (prev_d is not None):
                denials = list(prev_d or []) + list(summary["permission_denials"])
            else:
                denials = None
            b.update(seq=seq, ts=summary["ts"], session_id=summary["session_id"],
                     subtype=summary["subtype"], is_error=summary["is_error"],
                     denials_reported=denials is not None,
                     permission_denials=denials,
                     denials_count=len(denials) if denials is not None else None)
            self._publish_locked(b)
            decision = None
            if b is self.cur_turn:
                if b["interrupt_ts"] is not None:
                    decision = (b["interrupt_outcome"], b["reason"])
                elif len(b["results"]) >= b["expected_results"]:
                    if self.bg_tasks:
                        b["state"] = "esperando_background"
                    else:
                        decision = ("erro" if ev.get("is_error") else "concluido",
                                    "result %s" % ev.get("subtype"))
            elif b["closed_ts"] is None:  # brief novo, sem /send: so registra
                self._close_locked(b, "erro" if ev.get("is_error") else "concluido",
                                   "result sem /send")
        self.log("custo: turno=%s sessao=%s (seq=%s)" % (delta, total, seq))
        if decision:
            self.close_turn(decision[0], decision[1],
                            alert_level=None if decision[0] in ("concluido", "erro") else "action")
        return b

    def turn_status(self, now=None):
        """O que o /status mostra do turno em voo."""
        now = time.time() if now is None else now
        with self.turn_lock:
            b = self.cur_turn
            tools = [{"tool_use_id": k, "name": v["name"],
                      "age_s": round(now - v["ts"], 1)}
                     for k, v in self.tools_in_flight.items()]
            out = {"turn_in_flight": b is not None,
                   "last_event_ts": self.last_event_ts,
                   "last_event_age_s": (round(now - self.last_event_ts, 1)
                                        if self.last_event_ts else None),
                   "tool_in_flight": tools,
                   "background_tasks": len(self.bg_tasks),
                   "turn": None}
            if b is not None:
                t = turn_public(b)
                t["age_s"] = round(now - b["started_ts"], 1)
                out["turn"] = t
            out["limits"] = {"silence_warn_s": SILENCE_WARN_S,
                             "silence_kill_s": SILENCE_KILL_S,
                             "turn_max_s": TURN_MAX_S, "mcp_warn_s": MCP_WARN_S,
                             "mcp_kill_s": MCP_KILL_S,
                             "elicit_wait_s": ELICIT_WAIT_S}
            return out

    def turns_snapshot(self):
        with self.turn_lock:
            with self.turns_lock:
                return [turn_public(t) for t in self.turns]

    def reset_turn_on_spawn(self):
        """Processo novo: o brief em voo (se houver) morreu com o anterior."""
        if self.cur_turn is not None:
            self.close_turn("interrompido", "sessao do claude reiniciada")
        with self.turn_lock:
            self.tools_in_flight.clear()
            self.bg_tasks.clear()
            self.cost_base["last_total"] = None
            self.last_event_ts = time.time()

    def watch_turn(self, now=None):
        """Um tique do vigia sobre o brief em voo. Decide fora do lock e age depois."""
        now = time.time() if now is None else now
        warn, kill, close = [], None, None
        with self.turn_lock:
            b = self.cur_turn
            if b is None:
                return
            if not self.claude_alive():
                close = ("morto", "processo do claude morreu com o turno em voo")
            elif b["interrupt_ts"] is not None:
                if now - b["interrupt_ts"] >= CLOSE_GRACE_S:
                    close = (b["interrupt_outcome"],
                             "%s; sem result %.0fs depois do interrupt"
                             % (b["reason"], CLOSE_GRACE_S))
            else:
                age = now - b["started_ts"]
                silent = now - (self.last_event_ts or b["started_ts"])
                bmin = b.get("budget_min")
                if bmin and age >= bmin * 60 and age < TURN_MAX_S:
                    kill = ("orcamento", "passou do teto de %.0f min do brief (budget_min)" % bmin)
                elif age >= TURN_MAX_S:
                    kill = ("teto", "teto duro de %.0f min por turno" % (TURN_MAX_S / 60))
                elif b["state"] == "running" and silent >= SILENCE_KILL_S:
                    kill = ("stalled", "%.0fs sem nenhum evento" % silent)
                elif b["state"] == "running":
                    if silent >= SILENCE_WARN_S and b["warned"].get("silence") != self.last_event_ts:
                        b["warned"]["silence"] = self.last_event_ts
                        warn.append(("silencio", "%.0fs sem evento com turno em voo "
                                     "(interrupt em %.0fs)" % (silent, SILENCE_KILL_S),
                                     {"silent_s": round(silent, 1)}))
                    for tid, t in list(self.tools_in_flight.items()):
                        if not str(t["name"] or "").startswith("mcp__"):
                            continue
                        tage = now - t["ts"]
                        if tage >= MCP_KILL_S:
                            kill = ("mcp_longa", "chamada %s passou de %.0fs"
                                    % (t["name"], MCP_KILL_S))
                            break
                        if tage >= MCP_WARN_S and not b["warned"].get(tid):
                            b["warned"][tid] = True
                            warn.append(("mcp_lenta", "chamada %s em voo ha %.0fs (corte em %.0fs)"
                                         % (t["name"], tage, MCP_KILL_S),
                                         {"tool": t["name"], "tool_use_id": tid,
                                          "age_s": round(tage, 1)}))
        for kind, msg, extra in warn:
            if kind == "silencio":
                extra["pending"] = len(self.pending_snapshot())
                if ALERT_SCREENSHOT:
                    extra["screenshot"] = "/screenshot" if take_screenshot() else None
            self.bridge_alert(kind, "warn", msg, **extra)
        if close:
            self.close_turn(close[0], close[1])
        elif kill:
            self.mark_interrupt(kill[0], kill[1])
            self.interrupt_turn(kill[1])

    # ---------------- captura do brief + gates da esteira ----------------
    def start_capture(self, b, text):
        """Abre os arquivos do brief: texto do /send e stream (jsonl) dos eventos."""
        try:
            os.makedirs(self.turns_dir, exist_ok=True)
            base = os.path.join(self.turns_dir, "%s-brief%d" % (
                datetime.fromtimestamp(b["started_ts"]).strftime("%Y%m%d-%H%M%S"),
                b["brief_id"]))
            b["brief_path"] = base + ".md"
            b["stream_path"] = base + ".jsonl"
            with open(b["brief_path"], "w", encoding="utf-8") as f:
                f.write(text or "")
            open(b["stream_path"], "w", encoding="utf-8").close()
        except OSError as e:
            self.log("captura do brief falhou: %s" % e)
            b["stream_path"] = b["brief_path"] = None

    def capture_turn_event(self, ev):
        """Copia o evento para o stream do brief em voo (sem os parciais). Nunca levanta."""
        if ev.get("type") == "stream_event":
            return
        b = self.cur_turn
        path = b.get("stream_path") if b is not None else None
        if not path:
            return
        try:
            line = json.dumps(ev, ensure_ascii=False) + "\n"
            with CAPTURE_LOCK:
                with open(path, "a", encoding="utf-8") as f:
                    f.write(line)
        except (OSError, TypeError, ValueError) as e:
            self.log("captura do evento falhou: %s" % e)

    def _store_verify(self, brief_id, result):
        with self.turn_lock:
            with self.turns_lock:
                known = list(self.turns)
            for b in [self.cur_turn, self.last_brief] + known:
                if b is not None and b.get("brief_id") == brief_id:
                    b["verify"] = result
                    break
        self.verify_state["last"] = result

    def run_verify(self, snap):
        """Roda `driver/gates.py verify` do repo do brief. -> resultado publico. Nunca levanta."""
        script = gates_script(snap.get("repo"))
        base = {"brief_id": snap["brief_id"], "repo": snap.get("repo"), "ts": time.time()}
        if not script:
            return dict(base, available=False, motivo="repo sem %s" % GATES_REL)
        if not snap.get("stream_path") or not os.path.exists(snap["stream_path"]):
            return dict(base, available=True, overall=None, error="stream do brief ausente")
        cmd = build_verify_cmd(snap, script, len(self.pending_snapshot()))
        t0 = time.time()
        try:
            p = subprocess.run(cmd, cwd=snap["repo"], capture_output=True, text=True,
                               encoding="utf-8", errors="replace", timeout=VERIFY_TIMEOUT_S,
                               creationflags=SUB_NO_WINDOW,
                               env=dict(os.environ, PYTHONUTF8="1", PYTHONIOENCODING="utf-8"))
            lines = [ln for ln in p.stdout.splitlines() if ln.strip().startswith("{")]
            data = json.loads(lines[-1]) if lines else {"error": "verify sem JSON (rc=%s): %s"
                                                           % (p.returncode, p.stderr[-400:])}
        except (OSError, subprocess.TimeoutExpired, ValueError) as e:
            data = {"error": "verify falhou: %s" % e}
        return dict(base, available=True, seconds=round(time.time() - t0, 1),
                    overall=data.get("overall"), gates=data.get("gates"),
                    run=data.get("run"), error=data.get("error"),
                    stats={k: (data.get("stats") or {}).get(k) for k in (
                        "duration_s", "cost_turn_usd", "calls_total", "calls_mcp",
                        "max_mcp_call_s", "max_out_chars", "pending_end",
                        "permission_denials")})

    def _verify_thread(self, snap):
        self.verify_state["running"] += 1
        try:
            res = self.run_verify(snap)
            self._store_verify(snap["brief_id"], res)
            if not res.get("available"):
                return
            reds = [g for g in res.get("gates") or [] if g.get("status") == "fail"]
            self.log("verify do brief %s: %s (%d gate(s) vermelho(s)); run=%s"
                     % (snap["brief_id"], res.get("overall") or res.get("error"),
                        len(reds), res.get("run")))
            if res.get("error") or reds:
                self.bridge_alert("gates", "warn",
                                  "brief %s: %s" % (snap["brief_id"], res.get("error") or "; ".join(
                                      "%s: %s" % (g.get("id"), g.get("detalhe")) for g in reds)[:600]),
                                  brief_id=snap["brief_id"], overall=res.get("overall"),
                                  run=res.get("run"))
        except Exception as e:  # o verify nunca derruba a ponte
            self.log("verify do brief %s quebrou: %s" % (snap.get("brief_id"), e))
        finally:
            self.verify_state["running"] -= 1

    def schedule_verify(self, snap, wait=False):
        """Dispara o verify em segundo plano (o reader nao espera um subprocesso)."""
        if not snap or not snap.get("stream_path"):
            return None
        t = threading.Thread(target=self._verify_thread, args=(snap,), daemon=True)
        t.start()
        if wait:
            t.join(VERIFY_TIMEOUT_S + 5)
        return t

    def pipeline_snapshot(self):
        """O que o GET /pipeline devolve (repo desta sessao)."""
        repo = self.repo
        ts = self.turn_status()
        out = {"session": self.name, "repo": repo, "available": False,
               "ponte": {"alive": self.claude_alive(), "session_id": self.session_id,
                         "pending": len(self.pending_snapshot()),
                         "turn_in_flight": ts["turn_in_flight"],
                         "last_event_age_s": ts["last_event_age_s"],
                         "verify_rodando": self.verify_state["running"] > 0,
                         "ultimo_verify": self.verify_state["last"]}}
        script = gates_script(repo)
        if not script:
            out["motivo"] = "repo sem %s" % GATES_REL
            return out
        try:
            p = subprocess.run([sys.executable, script, "pipeline"], cwd=repo,
                               capture_output=True, text=True, encoding="utf-8",
                               errors="replace", timeout=PIPELINE_TIMEOUT_S,
                               creationflags=SUB_NO_WINDOW,
                               env=dict(os.environ, PYTHONUTF8="1", PYTHONIOENCODING="utf-8"))
            data = json.loads(p.stdout.strip().splitlines()[-1])
            out.update(available=True, status=data.get("status"), runs=data.get("runs"))
        except (OSError, subprocess.TimeoutExpired, ValueError, IndexError) as e:
            out["erro"] = "gates.py pipeline falhou: %s" % e
        return out

    # ---------------- login (cache por sessao) ----------------
    def _set_login(self, logged_in, expires_at, source, error=None):
        status, days = classify_login(logged_in, expires_at)
        with self.login_lock:
            self.login_state.update({"status": status, "expires_at": expires_at,
                                     "days_left": days, "logged_in": logged_in,
                                     "source": source, "checked_at": time.time(),
                                     "error": error})
            return dict(self.login_state)

    def check_login(self, force=False):
        """Estado atual do login. Reconsulta o CLI se o cache venceu, se pedido,
        ou se o ultimo estado nao era ok/warning (ex.: re-login depois de expirar)."""
        with self.login_lock:
            st = dict(self.login_state)
        fresh = (st["checked_at"] is not None
                 and time.time() - st["checked_at"] < LOGIN_CHECK_TTL
                 and st["status"] in ("ok", "warning"))
        if fresh and not force:
            # reclassifica contra o relogio atual sem chamar o CLI de novo
            st = self._set_login(st["logged_in"], st["expires_at"], st["source"], st["error"])
        else:
            logged_in, exp, err = query_auth_status()
            st = self._set_login(logged_in, exp, "auth status", err)
        self.report_login(st)
        return st

    def report_login(self, st):
        """Loga o estado do login de forma visivel (sem repetir o mesmo 'ok')."""
        s = st["status"]
        if s == "warning":
            self.log("!!! AVISO LOGIN: expira em %.1f dias (%s). Renove com `claude login`."
                     % (st["days_left"], st["expires_at"]))
        elif s == "expired":
            self.log("!!! LOGIN EXPIRADO em %s - turnos bloqueados ate novo `claude login`"
                     % st["expires_at"])
        elif s == "logged_out":
            self.log("!!! CLAUDE DESLOGADO - turnos bloqueados ate `claude login`")
        else:
            key = (s, st["expires_at"], st["error"])
            if key != self._last_login_key:
                self.log("login: %s (expira=%s)%s" % (s, st["expires_at"],
                         ("; " + st["error"]) if st["error"] else ""))
        self._last_login_key = (s, st["expires_at"], st["error"])

    def login_from_result(self, ev):
        """Atualiza a validade conhecida com o `credential_expires_at` do result."""
        exp = ev.get("credential_expires_at")
        if not exp:
            return
        with self.login_lock:
            same = self.login_state["expires_at"] == exp
            logged_in = self.login_state["logged_in"]
        if not same:
            self.report_login(self._set_login(logged_in, exp, "result.credential_expires_at"))

    # ---------------- modelo por turno ----------------
    def _record_fallback(self, requested, reason):
        self.model_fallback = {"requested": requested, "used": FALLBACK_MODEL,
                               "reason": reason, "ts": time.time()}
        self.model_failures[requested] = self.model_failures.get(requested, 0) + 1
        self.log("!!! FALLBACK DE MODELO: %s -> %s (%s; falhas=%d)"
                 % (requested, FALLBACK_MODEL, reason, self.model_failures[requested]))

    def switch_model(self, requested):
        """Troca o modelo da sessao preservando o contexto (--resume).
        Se o modelo pedido morrer rapido, volta para o Opus 5.5. Depois de
        MAX_MODEL_FAILURES falhas, o modelo pedido nem e mais tentado.
        -> o modelo efetivamente em uso."""
        with self.switch_lock:
            if not needs_model_restart(requested, self.current_model):
                return self.current_model
            if (requested != FALLBACK_MODEL
                    and self.model_failures.get(requested, 0) >= MAX_MODEL_FAILURES):
                self.log("modelo %s falhou %d vezes; mantendo %s"
                         % (requested, self.model_failures[requested], FALLBACK_MODEL))
                if self.current_model != FALLBACK_MODEL:
                    self.restart_claude(model=FALLBACK_MODEL, resume=self.session_id)
                return FALLBACK_MODEL
            resume = self.session_id
            self.log("troca de modelo: %s -> %s (resume=%s)"
                     % (self.current_model or "default", requested, resume))
            self.restart_claude(model=requested, resume=resume)
            deadline = time.time() + MODEL_PROBE_S
            while time.time() < deadline and self.claude_alive():
                time.sleep(0.1)
            if self.claude_alive():
                return requested
            if requested == FALLBACK_MODEL:
                self.log("!!! processo com %s morreu ao subir" % requested)
                return requested
            self._record_fallback(requested, "processo morreu em < %.0fs ao subir"
                                  % MODEL_PROBE_S)
            self.restart_claude(model=FALLBACK_MODEL, resume=resume)
            return FALLBACK_MODEL

    def fallback_after_model_error(self, ev):
        """Turno falhou por causa do modelo: volta para o Opus 5.5 (em thread,
        para nao travar o reader). O turno que falhou nao e reenviado."""
        requested = self.current_model
        if requested in (None, FALLBACK_MODEL):
            return
        self._record_fallback(requested, "turno falhou: %s"
                              % str(ev.get("result") or "")[:200])

        def run():
            with self.switch_lock:
                if self.current_model == requested:
                    self.restart_claude(model=FALLBACK_MODEL,
                                        resume=ev.get("session_id") or self.session_id)
        threading.Thread(target=run, daemon=True).start()

    def model_status(self):
        return {"model": self.current_model or self.cli_model,
                "model_requested": self.current_model,
                "model_cli": self.cli_model,
                "model_fallback": self.model_fallback}

    # ---------------- processo claude persistente ----------------
    def spawn_claude(self, model=None, resume=None):
        self.current_model = model
        self.cli_model = None
        self.reset_turn_on_spawn()
        self.log("iniciando claude (cwd=%s, model=%s, resume=%s)"
                 % (self.repo, model or "default", resume or "-"))
        with SPAWN_LOCK:
            with self.claude_lock:
                self.proc = self.backend.spawn(self, model, resume)
                self.session_start_ts = time.time()
                proc = self.proc
            self.session_id = resume  # com --resume a sessao continua a mesma
        threading.Thread(target=self.reader_loop, args=(proc,), daemon=True).start()
        self.log("claude iniciado (pid=%s)" % getattr(proc, "pid", "?"))
        self.save_state()

    def claude_alive(self):
        with self.claude_lock:
            p = self.proc
        return p is not None and self.backend is not None and self.backend.alive(p)

    def reader_loop(self, proc):
        """Le o stdout do claude linha a linha (NDJSON) ate o processo morrer."""
        try:
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(ev, dict):
                    continue
                seq = self.push_event(ev)
                etype = ev.get("type")
                current = proc is self.proc
                if current:
                    try:
                        self.on_stream_event(ev, seq)
                    except Exception as e:  # vigia nunca derruba o reader
                        self.log("falha no batimento (seq=%s): %s" % (seq, e))
                if etype == "system" and ev.get("subtype") == "init":
                    if current:
                        changed = self.session_id != ev.get("session_id")
                        self.session_id = ev.get("session_id")
                        self.cli_model = ev.get("model") or self.cli_model
                        if changed:
                            self.log("sessao pronta: session_id=%s model=%s (seq=%s)"
                                     % (self.session_id, self.cli_model, seq))
                            self.save_state()
                elif etype == "control_request":
                    try:
                        self.handle_control_request(ev, seq)
                    except Exception as e:  # politica nunca derruba o reader
                        self.log("falha na politica de control_request (seq=%s): %s"
                                 % (seq, e))
                elif etype == "control_cancel_request":
                    self.control_cancelled(ev)
                elif etype == "result":
                    subtype = ev.get("subtype", "success")
                    self.log("turno concluido: status=%s dur=%sms"
                             % ("done" if subtype == "success" else "error",
                                ev.get("duration_ms", 0)))
                    try:
                        if current:
                            self.on_result(ev, seq)
                        else:
                            self.record_turn(ev, seq)
                        self.login_from_result(ev)
                        if current and is_model_error(ev):
                            self.fallback_after_model_error(ev)
                    except Exception as e:  # registro nunca derruba o reader
                        self.log("falha ao registrar o turno (seq=%s): %s" % (seq, e))
        except Exception as e:
            self.log("reader encerrou: %s" % e)
        finally:
            try:
                proc.stdout.close()  # nao vazar o handle a cada restart
            except Exception:
                pass
        self.log("reader: stdout do claude fechou (sessao morta?)")

    def write_to_claude(self, obj):
        """Escreve um objeto NDJSON no stdin do claude desta sessao. ok/falha."""
        with self.claude_lock:
            p = self.proc
            if p is None or self.backend is None or not self.backend.alive(p):
                return False
            ok = self.backend.write(p, obj)
        if not ok:
            self.log("stdin do claude quebrou")
        return ok

    write = write_to_claude  # interface da Session base

    def send_to_claude(self, text):
        return self.write_to_claude({"type": "user",
                                     "message": {"role": "user", "content": text}})

    send_user = send_to_claude  # interface da Session base

    def respond_to_control(self, request_id, response):
        """Responde um control_request (ex.: aprovacao do MCP)."""
        ok = self.write_to_claude({"type": "control_response",
                                   "response": {"subtype": "success",
                                                "request_id": request_id,
                                                "response": response}})
        if ok:
            with self.pending_lock:
                self.pending.pop(request_id, None)
                self.pending_deadline.pop(request_id, None)
            self.capture_turn_event({"type": "control_response", "request_id": request_id,
                                     "origem": "ponte", "ts": time.time()})
            self.log("control_response enviado: id=%s" % request_id)
        return ok

    def interrupt_turn(self, reason):
        """Pede ao CLI para interromper o turno atual (control_request interrupt).
        Nunca reenvia o brief."""
        self._interrupt_n += 1
        rid = "bridge-interrupt-%s-%d-%d" % (self.name, os.getpid(), self._interrupt_n)
        ok = self.write_to_claude({"type": "control_request", "request_id": rid,
                                   "request": {"subtype": "interrupt"}})
        self.bridge_alert("interrupt", "action", "interrupt enviado (%s): %s"
                          % ("ok" if ok else "FALHOU", reason),
                          request_id=rid, ok=ok, reason=reason)
        return ok

    def interrupt(self, reason):  # interface da Session base
        self.mark_interrupt("interrompido", reason)
        return self.interrupt_turn(reason)

    def _kill_proc(self):
        with self.claude_lock:
            p = self.proc
        if p is not None and self.backend is not None:
            self.backend.terminate(p)  # terminate + wait(10) + kill
            try:
                p.stdin.close()
            except Exception:
                pass

    def restart_claude(self, model=None, resume=None):
        """Mata o claude desta sessao e sobe outro. Sem `model`, mantem o corrente."""
        with self.switch_lock:  # o vigia nao pode ressuscitar no meio
            if model is None:
                model = self.current_model
            self.log("reiniciando sessao do claude...")
            self.stopped = False
            self._kill_proc()
            with self.pending_lock:
                self.pending.clear()
                self.pending_deadline.clear()
            self.spawn_claude(model=model, resume=resume)

    def start_claude(self, model=None, resume=None):
        """Sobe o claude; se o --resume nao pegar (processo morre logo), sobe sem."""
        with self.switch_lock:
            self.stopped = False
            self.spawn_claude(model=model, resume=resume)
            if not resume:
                return
            deadline = time.time() + MODEL_PROBE_S
            while time.time() < deadline and self.claude_alive():
                time.sleep(0.1)
            if self.claude_alive():
                return
            self.bridge_alert("resume_falhou", "warn",
                              "--resume %s nao subiu; sessao nova no mesmo repo" % resume,
                              session_id=resume)
            self.spawn_claude(model=model, resume=None)

    def start(self, resume=None):
        """Interface da Session base (usada pelo gerenciador)."""
        if self.backend is None:
            raise SessionError("sessao %s sem backend" % self.name)
        self.start_claude(model=self.current_model, resume=resume)
        return self.proc

    def terminate(self):
        """Encerra de proposito (DELETE, parada de emergencia): sem respawn."""
        with self.switch_lock:
            self.stopped = True
            self._kill_proc()
            with self.claude_lock:
                self.proc = None
            with self.pending_lock:
                self.pending.clear()
                self.pending_deadline.clear()
        if self.cur_turn is not None:
            self.close_turn("interrompido", "sessao encerrada")
        self.log("sessao encerrada")

    # ---------------- estado persistente (F10), um por sessao ----------------
    def save_state(self):
        """Grava repo/modelo/sessao em sessions/<nome>/state.json, atomico, so quando mudou."""
        data = {"repo": self.repo, "model": self.current_model, "session_id": self.session_id}
        if data == self._saved_state:
            return
        out = dict(data, name=self.name, updated_at=time.time())
        tmp = self.state_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(out, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.state_path)
            self._saved_state = data
        except OSError as e:
            self.log("state.json falhou: %s" % e)

    def load_saved_state(self):
        """-> (state, origem). A default cai no state.json antigo da raiz (migracao
        da v2, so leitura) enquanto ainda nao tem o proprio."""
        st = load_state(self.state_path)
        if st:
            return st, self.state_path
        if self.legacy_state_path:
            st = load_state(self.legacy_state_path)
            if st:
                return st, self.legacy_state_path
        return {}, None

    # ---------------- vigia ----------------
    def maybe_respawn(self, now=None):
        """O claude morreu sozinho (C6): retoma a sessao com --resume. No maximo
        RESPAWN_MAX vezes em RESPAWN_WINDOW_S, para nao virar laco."""
        if not AUTO_RESPAWN or self.stopped or MANAGER.stopped:
            return
        now = time.time() if now is None else now
        with self.claude_lock:
            p = self.proc
        if p is None or self.backend.alive(p):
            return
        if not self.switch_lock.acquire(blocking=False):
            return  # troca de modelo / restart em andamento cuida disso
        try:
            with self.claude_lock:
                if self.proc is not p:
                    return
            self._respawns[:] = [t for t in self._respawns if now - t < RESPAWN_WINDOW_S]
            if len(self._respawns) >= RESPAWN_MAX:
                if not self._respawn_capped:
                    self._respawn_capped = True
                    self.bridge_alert("claude_morto", "action",
                                      "claude morreu %d vezes em %.0f min; nao retomo mais "
                                      "sozinho (POST /restart)"
                                      % (RESPAWN_MAX, RESPAWN_WINDOW_S / 60))
                return
            self._respawn_capped = False
            self._respawns.append(now)
            code = p.poll() if hasattr(p, "poll") else None
            self.bridge_alert("claude_morto", "action",
                              "processo do claude morreu (exit=%s); retomando com --resume %s"
                              % (code, self.session_id or "-"),
                              exit_code=code, session_id=self.session_id)
            self.start_claude(model=self.current_model, resume=self.session_id)
        finally:
            self.switch_lock.release()

    def watchdog_tick(self, now=None):
        now = time.time() if now is None else now
        self.expire_pending(now)
        self.watch_turn(now)
        self.maybe_respawn(now)

    # ---------------- status ----------------
    def status_dict(self):
        """O /status da v2, desta sessao (+ name)."""
        with self._lock:
            n = len(self.events)
            last = self.next_seq - 1
        up = round(time.time() - self.session_start_ts, 1) if self.session_start_ts else 0
        return {"name": self.name, "alive": self.claude_alive(),
                "session_id": self.session_id,
                "events": n, "last_seq": last, "uptime_s": up,
                "pending": len(self.pending_snapshot()),
                "repo": self.repo,
                "login": dict(self.login_state),
                "last_turn": (self.turns_snapshot() or [None])[-1],
                **self.turn_status(),
                "log_files": self.log_files_status(),
                **self.model_status()}


CAPTURE_LOCK = threading.Lock()


# ======================= gerenciador de sessoes =======================
class BridgeManager(SessionManager):
    """SessionManager com BridgeSession. O start de uma sessao nova roda FORA
    do lock do gerenciador (o --resume pode esperar MODEL_PROBE_S), entao
    /health e /sessions nunca ficam presos atras de um spawn."""

    def _new_session(self, name, repo, model=None):
        return BridgeSession(name, repo, self.bridge_dir, model=model,
                             backend=self.backend_factory(name))

    def create(self, name, repo, model=None, resume=None):
        name = validate_session_name(name)
        if self.stopped:
            raise SessionError("ponte em parada de emergencia; "
                               "limpe com POST /pc/emergency-stop "
                               '{"confirm": true, "action": "clear"}')
        if not isinstance(repo, str) or not repo or not os.path.isdir(repo):
            raise SessionError("diretorio invalido: %r" % (repo,))
        with self._lock:
            if name in self._sessions:
                raise SessionError("sessao %r ja existe" % name)
            if len(self._sessions) >= self.max_sessions:
                raise SessionError("limite de %d sessoes simultaneas" % self.max_sessions)
            session = self._new_session(name, repo, model=model)
            self._sessions[name] = session  # reserva o nome
        try:
            session.replay_jsonl()  # recriada com o mesmo nome: o seq continua
            session.start(resume=resume)
        except Exception as e:
            with self._lock:
                self._sessions.pop(name, None)
            session.error = str(e)
            raise SessionError("falha ao abrir a sessao %r: %s" % (name, e))
        with self._lock:
            self._save_registry_locked()
        log("sessao %s criada (repo=%s, model=%s, resume=%s)"
            % (name, session.repo, model or "default", resume or "-"))
        return session

    def default(self, repo=None):
        """A sessao default (registrada sem processo, se ainda nao existe)."""
        with self._lock:
            s = self._sessions.get(self.default_name)
            if s is None:
                s = self._new_session(self.default_name, repo or REPO_DIR)
                self._sessions[self.default_name] = s
            return s

    def ensure_default(self, repo, model=None, resume=None):
        """Garante a default viva (a dos endpoints legados): repo, historico e processo."""
        s = self.default(repo)
        if not s.claude_alive():
            s.repo = os.path.abspath(repo)
            n = s.replay_jsonl()
            if n:
                log("historico restaurado do disco: %d eventos" % n)
            s.check_login(force=True)
            s.start_claude(model=model, resume=resume)
        with self._lock:
            self._save_registry_locked()
        return s

    def sessions_snapshot(self):
        with self._lock:
            return list(self._sessions.values())

    def repos(self):
        with self._lock:
            return [s.repo for s in self._sessions.values()]


MANAGER = BridgeManager(BRIDGE_DIR, default_backend_factory(CLAUDE_EXE),
                        max_sessions=MAX_SESSIONS, default_name=DEFAULT_SESSION)
AUDIT = AuditLog(BRIDGE_DIR)


def default_session():
    """A sessao dos endpoints legados (sem id)."""
    return MANAGER.default()


def build_pc_context():
    """PcContext do momento: raizes = pasta do usuario + TEMP + repos das sessoes."""
    roots = [os.path.expanduser("~"), tempfile.gettempdir()]
    for repo in MANAGER.repos():
        if repo not in roots:
            roots.append(repo)
    return PcContext(PcConfig(BRIDGE_DIR, roots=roots), AUDIT, manager=MANAGER)


def pc_screenshot_first():
    """Screenshot via /pc/* (monitor=all). -> (caminho do 1o PNG | None, payload)."""
    code, payload = handle_pc_request("GET", "/pc/screenshot", {},
                                      {"monitor": ["all"]}, build_pc_context())
    if code != 200 or not payload.get("shots"):
        return None, payload
    return payload["shots"][0]["path"], payload


def take_screenshot():
    """Usado pelo alerta de silencio do vigia. ok/falha."""
    try:
        path, payload = pc_screenshot_first()
    except Exception as e:
        log("screenshot falhou: %s" % e)
        return False
    if path is None:
        log("screenshot falhou: %s" % payload.get("error"))
    return path is not None


def watchdog_loop():
    """Um thread so: a cada tique, aplica o vigia em cada sessao."""
    while True:
        time.sleep(WATCH_TICK_S)
        for s in MANAGER.sessions_snapshot():
            try:
                s.watchdog_tick()
            except Exception as e:  # o vigia nunca morre
                log("vigia: erro no tique (sessao %s): %s" % (s.name, e))


def tail(path, n):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.readlines()[-n:]
    except OSError:
        return []


# ---------------- /file: baixar arquivos do repo da sessao ----------------
FILE_TYPES = {
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".webp": "image/webp", ".gif": "image/gif",
    ".txt": "text/plain; charset=utf-8", ".md": "text/markdown; charset=utf-8",
    ".json": "application/json; charset=utf-8", ".log": "text/plain; charset=utf-8",
}
FILE_MAX_BYTES = 20 * 1024 * 1024


def resolve_repo_file(repo_dir, rel):
    """-> (http_code, caminho_absoluto | mensagem_de_erro, content_type | None).

    Pura (sem HTTP) para ser testavel. Rejeita caminho absoluto, drive, UNC,
    ':' (streams NTFS) e NUL; resolve links/junctions com realpath e exige que
    o alvo fique dentro da raiz resolvida do repo.
    """
    if not rel or not isinstance(rel, str):
        return 400, "parametro path ausente", None
    if "\x00" in rel:
        return 400, "path invalido", None
    if os.path.isabs(rel) or rel.startswith(("/", "\\")) or os.path.splitdrive(rel)[0][:1] in ("\\", "/") \
            or (len(rel) >= 3 and rel[1] == ":" and rel[2] in "\\/"):
        return 403, "path deve ser relativo ao repo", None
    if ":" in rel:  # "C:rel" (relativo a drive) e streams NTFS "a.md:x"
        return 400, "path invalido", None
    root = os.path.realpath(repo_dir)
    full = os.path.realpath(os.path.join(root, rel))
    nroot, nfull = os.path.normcase(root), os.path.normcase(full)
    try:
        inside = os.path.commonpath([nroot, nfull]) == nroot
    except ValueError:  # drives diferentes
        inside = False
    if not inside or nfull == nroot:
        return 403, "fora da raiz do repo", None
    ctype = FILE_TYPES.get(os.path.splitext(full)[1].lower())
    if ctype is None:
        return 415, "extensao nao servida", None
    if not os.path.isfile(full):
        return 404, "arquivo inexistente", None
    if os.path.getsize(full) > FILE_MAX_BYTES:
        return 413, "arquivo maior que %d MB" % (FILE_MAX_BYTES // (1024 * 1024)), None
    return 200, full, ctype


class BridgeHTTPServer(ThreadingHTTPServer):
    """No Windows, SO_REUSEADDR deixa um segundo processo escutar na MESMA
    porta; aqui a porta ocupada tem que falhar o bind (F21)."""
    allow_reuse_address = os.name != "nt"
    daemon_threads = True

    def server_bind(self):
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


BIND_RETRY_S = float(os.environ.get("BRIDGE_BIND_RETRY_S", "90"))


def bind_http():
    """Faz o bind ANTES de abrir o claude. No boot o IP do Tailscale pode ainda
    nao existir: tenta por BIND_RETRY_S. -> servidor ou None."""
    deadline = time.time() + BIND_RETRY_S
    tries = 0
    while True:
        tries += 1
        try:
            return BridgeHTTPServer((BIND_IP, PORT), Handler)
        except OSError as e:
            if time.time() >= deadline:
                log("!!! bind em %s:%d falhou %d vez(es) (%s); saindo SEM abrir o claude"
                    % (BIND_IP, PORT, tries, e))
                return None
            if tries == 1 or tries % 10 == 0:
                log("bind em %s:%d falhou (%s); tentando de novo por ate %.0fs"
                    % (BIND_IP, PORT, e, BIND_RETRY_S))
            time.sleep(min(2.0, max(0.2, BIND_RETRY_S / 5)))


def split_session_path(path):
    """'/sessions/{nome}/resto' -> (nome, '/resto'); outra rota -> (None, path)."""
    parts = [unquote(p) for p in path.split("/") if p]
    if len(parts) >= 2 and parts[0] == "sessions":
        return parts[1], "/" + "/".join(parts[2:])
    return None, path


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    # ---- respostas ----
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

    def _png(self, path):
        try:
            with open(path, "rb") as f:
                body = f.read()
        except OSError:
            return self._json({"ok": False, "error": "screenshot ausente"}, 500)
        self.send_response(200)
        self.send_header("Content-Type", "image/png")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _file(self, s, rel):
        code, target, ctype = resolve_repo_file(s.repo, rel)
        if code != 200:
            return self._json({"ok": False, "error": target, "path": rel}, code)
        try:
            size = os.path.getsize(target)
            f = open(target, "rb")
        except OSError:
            return self._json({"ok": False, "error": "falha ao ler", "path": rel}, 500)
        with f:
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             'inline; filename="%s"' % os.path.basename(target).replace('"', ""))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            while True:
                chunk = f.read(256 * 1024)
                if not chunk:
                    break
                self.wfile.write(chunk)
        s.log("/file servido: %s (%d bytes)" % (rel, size))

    def _read_body(self):
        try:
            n = int(self.headers.get("Content-Length", 0))
        except ValueError:
            n = 0
        try:
            data = json.loads(self.rfile.read(n).decode("utf-8") or "{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            data = {}
        return data if isinstance(data, dict) else {}

    def _pc(self, method, path, body, query):
        code, payload = handle_pc_request(method, path, body, query, build_pc_context())
        return self._json(payload, code)

    def _resolve(self, path):
        """-> (sessao, resto) ou (None, None) depois de responder 404."""
        name, rest = split_session_path(path)
        if name is None:
            return default_session(), path  # legado: resolve para a default
        s = MANAGER.get(name)
        if s is None:
            self._json({"ok": False, "error": "sessao %r nao existe" % name}, 404)
            return None, None
        return s, ("/status" if rest == "/" else rest)  # GET /sessions/{nome}

    # ---- GET ----
    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)

        if u.path.startswith("/pc/"):
            return self._pc("GET", u.path, {}, q)

        if u.path == "/health":
            s = default_session()
            return self._json({"ok": True, "ts": time.time(),
                               "session": "alive" if s.claude_alive() else "dead",
                               "session_id": s.session_id,
                               "version": "3", "sessions": MANAGER.names()})

        if u.path == "/sessions":
            return self._json({"ok": True, "sessions": MANAGER.list_sessions(),
                               "max_sessions": MANAGER.max_sessions,
                               "stopped": MANAGER.stopped})

        if u.path == "/transcript":
            return self._html(render_transcript_html(MANAGER.list_sessions(),
                                                     MANAGER.default_name))

        if u.path == "/screenshot":  # legado: via /pc/*, primeiro PNG
            path, payload = pc_screenshot_first()
            if path is None:
                return self._json({"ok": False, "error": "falha ao capturar a tela",
                                   "detail": payload.get("error")}, 500)
            return self._png(path)

        s, rest = self._resolve(u.path)
        if s is None:
            return

        if rest == "/status":
            out = s.status_dict()
            if u.path == "/status":
                out.pop("name", None)  # /status legado: mesmo formato da v2
            return self._json(out)

        if rest == "/turns":
            return self._json({"turns": s.turns_snapshot()})

        if rest == "/pipeline":
            return self._json(s.pipeline_snapshot())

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
                out, info = s.events_since(since)
                if out or time.time() >= deadline:
                    break
                time.sleep(0.4)
            if info["gap"]:  # o poller perdeu eventos: dizer, nao esconder (F12)
                return self._json({"events": out, **info})
            return self._json({"events": out})

        if rest == "/pending":
            return self._json({"pending": s.pending_snapshot()})

        if rest == "/file":
            return self._file(s, q.get("path", [""])[0])

        if rest == "/logs":
            try:
                n = min(int(q.get("lines", ["100"])[0]), 500)
            except ValueError:
                n = 100
            return self._json({"server": tail(LOG_PATH, n),
                               "stderr": tail(s.err_path, n)})

        return self._json({"error": "not found"}, 404)

    # ---- POST ----
    def do_POST(self):
        u = urlparse(self.path)
        data = self._read_body()

        if u.path.startswith("/pc/"):
            return self._pc("POST", u.path, data, {})

        if u.path == "/sessions":
            model, err = resolve_model(data.get("model"))
            if err:
                return self._json({"ok": False, "error": err}, 400)
            resume = data.get("resume")
            if resume is not None and not (isinstance(resume, str) and resume):
                return self._json({"ok": False, "error": "resume invalido"}, 400)
            try:
                s = MANAGER.create(data.get("name", ""), data.get("repo", ""),
                                   model=model, resume=resume)
            except SessionError as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            return self._json({"ok": True, **s.status_dict()})

        s, rest = self._resolve(u.path)
        if s is None:
            return

        if rest == "/send":
            return self._send(s, data)
        if rest == "/respond":
            return self._respond(s, data)
        if rest == "/interrupt":
            return self._interrupt(s, data)
        if rest == "/restart":
            if MANAGER.stopped:
                return self._json({"ok": False, "error": "parada de emergencia ativa"}, 409)
            s.restart_claude()  # sessao nova (mesmo comportamento do /restart da v2)
            with MANAGER._lock:
                MANAGER._save_registry_locked()
            return self._json({"ok": True, "name": s.name,
                               "session": "alive" if s.claude_alive() else "dead"})
        if rest == "/switch-repo":
            if MANAGER.stopped:
                return self._json({"ok": False, "error": "parada de emergencia ativa"}, 409)
            path = data.get("path", "")
            if not path or not isinstance(path, str) or not os.path.isdir(path):
                return self._json({"ok": False, "error": "diretorio invalido"}, 400)
            s.repo = os.path.abspath(path)
            s.log("repo trocado para %s" % s.repo)
            s.restart_claude()  # sessao nova no repo novo; o spawn grava o state.json
            with MANAGER._lock:
                MANAGER._save_registry_locked()
            return self._json({"ok": True, "name": s.name, "repo": s.repo,
                               "session": "alive" if s.claude_alive() else "dead"})

        return self._json({"error": "not found"}, 404)

    def _send(self, s, data):
        text = data.get("text", "")
        if not text or not isinstance(text, str):
            return self._json({"ok": False, "error": "text vazio"}, 400)
        requested, err = resolve_model(data.get("model"))
        if err:
            return self._json({"ok": False, "error": err}, 400)
        queue = data.get("queue") is True
        meta, err = parse_send_meta(data)
        if err:
            return self._json({"ok": False, "error": err}, 400)
        switching = needs_model_restart(requested, s.current_model)
        if s.turn_in_flight and s.claude_alive() and not switching and not queue:
            return self._json({"ok": False, "error":
                               "turno em andamento (use \"queue\": true para "
                               "enfileirar de proposito, ou POST /interrupt)",
                               **s.turn_status()}, 409)
        if not switching and not s.claude_alive():
            return self._json({"ok": False, "error": "sessao morta"}, 500)
        login = s.check_login()
        if login["status"] in ("expired", "logged_out"):
            s.log("turno NAO iniciado: login %s" % login["status"])
            return self._json({"ok": False,
                               "error": "login %s" % ("expirado" if login["status"] == "expired"
                                                      else "ausente"),
                               "login": login}, 403)
        if switching:
            if s.turn_in_flight and s.claude_alive():
                return self._json({"ok": False, "error":
                                   "turno em andamento; troca de modelo so "
                                   "entre turnos"}, 409)
            s.switch_model(requested)
            if not s.claude_alive():
                return self._json({"ok": False, "error": "sessao morta",
                                   **s.model_status()}, 500)
        with s._lock:
            after_seq = s.next_seq - 1
        if not s.send_to_claude(text):
            return self._json({"ok": False, "error": "falha ao escrever no claude"}, 500)
        queued = s.turn_in_flight and queue
        user_seq = s.push_event({"type": "user",
                                 "message": {"role": "user", "content": text}})
        b = s.open_turn(user_seq, s.current_model, queued=queued, meta=meta, text=text)
        if not queued and not (meta.get("budget_min") and meta.get("budget_usd")):
            s.log("turno %s sem budget_min/budget_usd: o gate B3 vai falhar no verify"
                  % b["brief_id"])
        s.log("turno %s (%d chars; after_seq=%d; model=%s; brief=%s)"
              % ("enfileirado" if queued else "iniciado", len(text), after_seq,
                 s.current_model or "default", b["brief_id"]))
        out = {"ok": True, "session": s.name, "after_seq": after_seq,
               "brief_id": b["brief_id"], "queued": queued, **s.model_status(),
               "budget": {"budget_min": b.get("budget_min"), "budget_usd": b.get("budget_usd")}}
        if login["status"] == "warning":
            out["login_warning"] = ("login expira em %.1f dias (%s)"
                                    % (login["days_left"], login["expires_at"]))
        return self._json(out)

    def _respond(self, s, data):
        rid = data.get("request_id", "")
        resp = data.get("response", {})
        if not rid or not isinstance(resp, dict):
            return self._json({"ok": False, "error": "request_id/response invalidos"}, 400)
        if not s.claude_alive():
            return self._json({"ok": False, "error": "sessao morta"}, 500)
        if s.respond_to_control(rid, resp):
            return self._json({"ok": True})
        return self._json({"ok": False, "error": "falha ao escrever no claude"}, 500)

    def _interrupt(self, s, data):
        if not s.claude_alive():
            return self._json({"ok": False, "error": "sessao morta"}, 500)
        if not s.turn_in_flight and data.get("force") is not True:
            return self._json({"ok": False, "error": "sem turno em voo "
                               "(\"force\": true manda mesmo assim)"}, 409)
        reason = str(data.get("reason") or "pedido via POST /interrupt")[:200]
        s.mark_interrupt("interrompido", reason)
        ok = s.interrupt_turn(reason)
        return self._json({"ok": ok, **s.turn_status()}, 200 if ok else 500)

    # ---- DELETE ----
    def do_DELETE(self):
        u = urlparse(self.path)
        name, rest = split_session_path(u.path)
        if name is None or rest not in ("/", ""):
            return self._json({"error": "not found"}, 404)
        if name == MANAGER.default_name:
            return self._json({"ok": False, "error": "a sessao default nao pode ser "
                               "apagada (endpoints legados dependem dela)"}, 400)
        try:
            out = MANAGER.delete(name)
        except SessionError as e:
            return self._json({"ok": False, "error": str(e)}, 404)
        log("sessao %s apagada (JSONL fica no disco)" % name)
        return self._json(out)


def restore_other_sessions(registry):
    """Recria as sessoes (alem da default) do sessions.json, so as com repo
    valido, retomando cada uma com --resume do proprio state.json."""
    for item in registry:
        name = item.get("name")
        if name == DEFAULT_SESSION:
            continue
        try:
            name = validate_session_name(name)
        except SessionError as e:
            log("sessions.json: %s; ignorada" % e)
            continue
        st = load_state(os.path.join(BRIDGE_DIR, "sessions", name, "state.json")) or item
        repo, model, resume, why = restore_plan(st, None)
        if repo is None:
            log("sessao %s nao restaurada: %s" % (name, why))
            continue
        try:
            MANAGER.create(name, repo, model=model, resume=resume)
        except SessionError as e:
            log("sessao %s nao restaurada: %s" % (name, e))


def main():
    log("== ponte v3 - multi-sessao + /pc/* (pid=%d) ==" % os.getpid())
    registry = MANAGER.load_registry()  # antes de qualquer gravacao do registro
    d = default_session()
    state, origin = d.load_saved_state()
    if origin == LEGACY_STATE_PATH:
        log("migracao: sessao default restaurada do state.json da v2 (%s, so leitura)" % origin)
    repo, model, resume, why = restore_plan(state, REPO_DIR)
    if repo != REPO_DIR:
        log("repo do argumento (%s) substituido pelo state.json: %s" % (REPO_DIR, repo))
    log("repo=%s bind=%s:%d model=%s resume=%s (%s)"
        % (repo, BIND_IP, PORT, model or "default", resume or "-", why))
    if not os.path.isfile(CLAUDE_EXE):
        log("AVISO: claude nao encontrado em %s (env CLAUDE_EXE p/ override)" % CLAUDE_EXE)
    srv = bind_http()  # F21: sem porta, nao abre claude nenhum
    if srv is None:
        sys.exit(2)
    MANAGER.ensure_default(repo, model=model, resume=resume)
    restore_other_sessions(registry)
    threading.Thread(target=watchdog_loop, daemon=True).start()
    log("HTTP no ar em http://%s:%d (sessoes: %s)" % (BIND_IP, PORT, ", ".join(MANAGER.names())))
    log("Transcricao ao vivo em http://%s:%d/transcript" % (BIND_IP, PORT))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("encerrando (Ctrl+C)")
    finally:
        for s in MANAGER.sessions_snapshot():
            try:
                s._kill_proc()
            except Exception:
                pass


if __name__ == "__main__":
    main()
