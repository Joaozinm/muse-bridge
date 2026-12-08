#!/usr/bin/env python3
"""Interacao direta com o PC (ponte v3, /pc/*) — modulo NOVO, stdlib apenas.

Independe de qualquer sessao Claude: sao operacoes do proprio servidor
da ponte sobre a maquina onde ele roda (o PC do Joao).

O que tem aqui:
  * exec de comando PowerShell (timeout, cwd, saida capturada);
  * listar / ler / escrever arquivo (so dentro de raizes permitidas);
  * listar processos;
  * abrir app / arquivo;
  * screenshot (um monitor ou todos);
  * entrada de mouse / teclado (LIGADA por padrao — decisao 4 do Joao,
    2026-12-08: controle total do PC; exige "confirm": true em cada
    pedido);
  * parada de emergencia (mata as sessoes e trava a abertura de novas);
  * log de auditoria de TODA chamada /pc/* em pc-audit.jsonl.

Seguranca:
  * O servidor so escuta no IP Tailscale (isso nao muda na v3).
  * exec bloqueia padroes destrutivos obvios, salvo "confirm": true.
  * Arquivos so dentro das raizes permitidas (por padrao: a pasta do
    usuario + os repos das sessoes + o TEMP do Windows). Nada de
    C:\\Windows, System32, Program Files ou raiz de unidade.
  * Tudo e auditado. A auditoria nunca e apagada por este modulo.

Os trechos PowerShell abaixo sao autorais, ASCII puro (o Install.ps1
ensinou que .ps1 com acento e $ErrorActionPreference = "Stop" quebram
tudo: aqui e sempre "Continue" + checagem de codigo de saida).

No Linux (esta VM) as operacoes de Windows devolvem 501, salvo quando
um `runner` falso e injetado (e o que os testes fazem).
"""

import base64
import json
import os
import re
import subprocess
import sys
import threading
import time

AUDIT_NAME = "pc-audit.jsonl"
STOP_NAME = "emergency-stop.json"
DEFAULT_TIMEOUT_S = 60
MAX_TIMEOUT_S = 300
MAX_FILE_BYTES = 20 * 1024 * 1024
MAX_READ_BYTES = 1024 * 1024

# Padroes destrutivos obvios no comando. Se algum casar e o pedido nao
# trouxer "confirm": true, o exec e recusado (403). A lista e curta de
# proposito: ela trava o acidente, nao o uso legitimo. Ampliar a lista
# e decisao do Joao (ver DECISIONS.md).
DESTRUCTIVE_PATTERNS = [
    r"remove-item\b.*-recurse",
    r"\brd\b\s+/s", r"\brmdir\b\s+/s", r"\bdel\b\s+/s",
    r"\bformat\b", r"\bdiskpart\b", r"\bclear-disk\b",
    r"\breg\s+delete\b", r"\breg\s+add\b.*\\(CurrentVersion\\Run|RunOnce)",
    r"\bshutdown\b", r"\bstop-computer\b", r"\brestart-computer\b",
    r"\bremove-partition\b", r"\bremove-volume\b",
    r"\breset-computer\b", r"\bclean\b.*\bdisk\b",
    r"\bwmic\b.*\bdelete\b", r"\buninstall\b",
    r"\|\s*remove-item\b",
    r"remove-item\b.*\bC:\\Windows\b",
    r"remove-item\b.*\bC:\\Program Files\b",
    r"\bdel\b.*\bC:\\Windows\b",
]
DESTRUCTIVE_RE = re.compile("|".join("(%s)" % p for p in DESTRUCTIVE_PATTERNS),
                            re.IGNORECASE)

# Pastas que nunca entram nas raizes permitidas, mesmo que o pedido tente.
FORBIDDEN_ROOTS_WINDOWS = [
    r"C:\Windows", r"C:\Program Files", r"C:\Program Files (x86)",
    r"C:\ProgramData\Microsoft",
]
FORBIDDEN_DRIVE_ROOT = re.compile(r"^[A-Za-z]:[\\/]?$")


class PcError(Exception):
    """Erro de operacao /pc/*: carrega o codigo HTTP da resposta."""

    def __init__(self, message, code=400):
        super().__init__(message)
        self.message = message
        self.code = code


class AuditLog:
    """Append-only de auditoria (JSONL) + cauda em memoria."""

    def __init__(self, bridge_dir, max_mem=200):
        self.path = os.path.join(bridge_dir, AUDIT_NAME)
        self.max_mem = max_mem
        self._lock = threading.Lock()
        self._mem = []

    def record(self, action, args, ok, detail="", duration_s=None):
        entry = {"ts": time.time(), "action": action, "args": args,
                 "ok": bool(ok), "detail": str(detail)[:500]}
        if duration_s is not None:
            entry["duration_s"] = round(duration_s, 3)
        line = (json.dumps(entry, ensure_ascii=False) + "\n").encode("utf-8")
        with self._lock:
            self._mem.append(entry)
            del self._mem[:-self.max_mem]
            try:
                with open(self.path, "ab") as f:
                    f.write(line)
            except OSError:
                pass
        return entry

    def tail(self, n=100):
        with self._lock:
            return [dict(e) for e in self._mem[-n:]]


class PcConfig:
    """Configuracao de /pc/*. `roots` sao as raizes permitidas para
    arquivos e para o cwd do exec. `input_enabled` vem do ambiente."""

    def __init__(self, bridge_dir, roots=None, input_enabled=None,
                 allow_non_windows=False):
        self.bridge_dir = bridge_dir
        self.roots = [os.path.abspath(r) for r in (roots or [])]
        self.shots_dir = os.path.join(bridge_dir, "screenshots")
        os.makedirs(self.shots_dir, exist_ok=True)
        if input_enabled is None:
            # Decisao 4 do Joao (2026-12-08): mouse/teclado LIGADO por
            # padrao (controle total do PC). Desligar explicito:
            # BRIDGE_PC_INPUT_ENABLED=0. Cada pedido ainda exige
            # "confirm": true (ver pc_input).
            input_enabled = os.environ.get("BRIDGE_PC_INPUT_ENABLED",
                                           "1") == "1"
        self.input_enabled = bool(input_enabled)
        self.allow_non_windows = bool(allow_non_windows) or \
            os.environ.get("BRIDGE_PC_ALLOW_NON_WINDOWS", "0") == "1"

    def is_windows(self):
        return os.name == "nt" or self.allow_non_windows


def _norm(path):
    return os.path.normcase(os.path.realpath(path))


def resolve_allowed(path, roots):
    """-> caminho absoluto resolvido, se estiver dentro de uma raiz
    permitida e fora das pastas proibidas. Levanta PcError (403) se nao."""
    if not isinstance(path, str) or not path or "\x00" in path:
        raise PcError("path invalido", 400)
    if FORBIDDEN_DRIVE_ROOT.match(path.strip()):
        raise PcError("raiz de unidade nao permitida", 403)
    full = _norm(os.path.abspath(path))
    for bad in FORBIDDEN_ROOTS_WINDOWS:
        if full.startswith(_norm(bad)):
            raise PcError("pasta de sistema nao permitida: %s" % bad, 403)
    for root in roots:
        nroot = _norm(root)
        try:
            inside = os.path.commonpath([nroot, full]) == nroot
        except ValueError:
            inside = False
        if inside and full != nroot:
            return full
        if inside and full == nroot:
            return full
    raise PcError("fora das raizes permitidas", 403)


def find_destructive(command):
    """-> o padrao destrutivo que casou, ou None."""
    if not isinstance(command, str):
        return None
    m = DESTRUCTIVE_RE.search(command)
    return m.group(0) if m else None


# ---------------- runner padrao (subprocess) ----------------

def default_runner(argv, timeout):
    """Roda argv e devolve um objeto com returncode/stdout/stderr."""
    try:
        return subprocess.run(argv, capture_output=True, text=True,
                              timeout=timeout, encoding="utf-8",
                              errors="replace")
    except subprocess.TimeoutExpired as e:
        out = e.stdout.decode("utf-8", "replace") \
            if isinstance(e.stdout, bytes) else (e.stdout or "")
        err = e.stderr.decode("utf-8", "replace") \
            if isinstance(e.stderr, bytes) else (e.stderr or "")
        r = subprocess.CompletedProcess(argv, -1, stdout=out, stderr=err)
        r.timed_out = True
        return r


_PS_BARE_ARG = re.compile(r"^[A-Za-z0-9_:\\./][A-Za-z0-9_:\\./-]*$")


def ps_arg(value):
    """Um argumento como token literal do PowerShell: sem aspas quando e um
    token seguro (caminho sem espaco, inteiro, palavra), senao entre aspas
    simples ('' escapa a aspa). Nada aqui e interpretado como codigo."""
    s = str(value)
    if _PS_BARE_ARG.match(s):
        return s
    return "'" + s.replace("'", "''") + "'"


def powershell_argv(script, extra_args=None):
    """powershell com -NoProfile, sem "Stop" (gotcha do Windows).

    Com -Command, os argumentos que vem depois do script NAO chegam em $args:
    o PowerShell junta tudo num texto so e executa. Por isso, com argumentos,
    o script vira um scriptblock invocado com eles (`& { script } a1 a2`),
    cada um como token literal (ps_arg)."""
    if not extra_args:
        return ["powershell", "-NoProfile", "-NonInteractive", "-Command",
                "$ErrorActionPreference = \"Continue\"; " + script]
    return (["powershell", "-NoProfile", "-NonInteractive", "-Command",
             "$ErrorActionPreference = \"Continue\"; & {" + script + "}"]
            + [ps_arg(a) for a in extra_args])


# ---------------- trechos PowerShell (autorais, ASCII puro) ----------------

PS_LIST_PROCESSES = r"""
Get-CimInstance Win32_Process | Select-Object Name, ProcessId, CommandLine |
ConvertTo-Json -Compress
"""

PS_SCREENSHOT_ALL = r"""
Add-Type -AssemblyName System.Windows.Forms, System.Drawing
$i = 0
foreach ($s in [System.Windows.Forms.Screen]::AllScreens) {
  $b = $s.Bounds
  $bmp = New-Object System.Drawing.Bitmap($b.Width, $b.Height)
  $g = [System.Drawing.Graphics]::FromImage($bmp)
  $g.CopyFromScreen($b.Location, [System.Drawing.Point]::Empty, $b.Size)
  $bmp.Save($args[$i], [System.Drawing.Imaging.ImageFormat]::Png)
  $g.Dispose(); $bmp.Dispose()
  $i++
}
Write-Output $i
"""

PS_SCREENSHOT_ONE = r"""
Add-Type -AssemblyName System.Windows.Forms, System.Drawing
$screens = [System.Windows.Forms.Screen]::AllScreens
$b = $screens[$args[1]].Bounds
$bmp = New-Object System.Drawing.Bitmap($b.Width, $b.Height)
$g = [System.Drawing.Graphics]::FromImage($bmp)
$g.CopyFromScreen($b.Location, [System.Drawing.Point]::Empty, $b.Size)
$bmp.Save($args[0], [System.Drawing.Imaging.ImageFormat]::Png)
$g.Dispose(); $bmp.Dispose()
Write-Output 1
"""

# Mouse: SetCursorPos + mouse_event (user32). Texto/tecla: SendKeys.
PS_MOUSE = r"""
Add-Type @"
using System;
using System.Runtime.InteropServices;
public static class M {
  [DllImport("user32.dll")] public static extern bool SetCursorPos(int X, int Y);
  [DllImport("user32.dll")] public static extern void mouse_event(uint dwFlags, uint dx, uint dy, uint dwData, UIntPtr dwExtraInfo);
}
"@
[M]::SetCursorPos([int]$args[0], [int]$args[1])
if ($args[2] -eq "left") { [M]::mouse_event(0x0002,0,0,0,[UIntPtr]::Zero); [M]::mouse_event(0x0004,0,0,0,[UIntPtr]::Zero) }
elseif ($args[2] -eq "right") { [M]::mouse_event(0x0008,0,0,0,[UIntPtr]::Zero); [M]::mouse_event(0x0010,0,0,0,[UIntPtr]::Zero) }
elseif ($args[2] -eq "double") { [M]::mouse_event(0x0002,0,0,0,[UIntPtr]::Zero); [M]::mouse_event(0x0004,0,0,0,[UIntPtr]::Zero); [M]::mouse_event(0x0002,0,0,0,[UIntPtr]::Zero); [M]::mouse_event(0x0004,0,0,0,[UIntPtr]::Zero) }
"""

PS_SENDKEYS = r"""
Add-Type -AssemblyName System.Windows.Forms
[System.Windows.Forms.SendKeys]::SendWait($args[0])
"""

# SendKeys: + ^ % ~ ( ) { } sao especiais; escapar com chaves.
SENDKEYS_SPECIAL = set("+^%~(){}")


def sendkeys_escape(text):
    out = []
    for ch in str(text):
        if ch in SENDKEYS_SPECIAL:
            out.append("{%s}" % ch)
        else:
            out.append(ch)
    return "".join(out)


# Teclas nomeadas -> sequencia SendKeys.
KEY_MAP = {
    "enter": "{ENTER}", "tab": "{TAB}", "esc": "{ESC}", "escape": "{ESC}",
    "space": " ", "backspace": "{BS}", "delete": "{DEL}",
    "up": "{UP}", "down": "{DOWN}", "left": "{LEFT}", "right": "{RIGHT}",
    "home": "{HOME}", "end": "{END}", "pageup": "{PGUP}",
    "pagedown": "{PGDN}", "insert": "{INS}",
}
for _i in range(1, 13):
    KEY_MAP["f%d" % _i] = "{F%d}" % _i


# ---------------- contexto e dispatcher ----------------

class PcContext:
    """Tudo que o dispatcher precisa: config, auditoria, gerenciador de
    sessoes (para a parada de emergencia) e o runner injetavel."""

    def __init__(self, config, audit, manager=None, runner=None):
        self.config = config
        self.audit = audit
        self.manager = manager
        self.runner = runner or default_runner


def _require_windows(ctx):
    if not ctx.config.is_windows():
        raise PcError("operacao /pc/* exige Windows (esta maquina e %s)"
                      % sys.platform, 501)


def pc_health(ctx):
    return {"ok": True, "platform": sys.platform,
            "windows": ctx.config.is_windows(),
            "input_enabled": ctx.config.input_enabled,
            "roots": ctx.config.roots,
            "audit": ctx.audit.path}


def pc_exec(ctx, body):
    """POST /pc/exec {command, cwd?, timeout?, confirm?}"""
    _require_windows(ctx)
    command = body.get("command", "")
    if not isinstance(command, str) or not command.strip():
        raise PcError("command vazio", 400)
    timeout = body.get("timeout", DEFAULT_TIMEOUT_S)
    try:
        timeout = float(timeout)
    except (TypeError, ValueError):
        raise PcError("timeout invalido", 400)
    timeout = min(max(timeout, 1), MAX_TIMEOUT_S)
    cwd = body.get("cwd")
    if cwd:
        cwd = resolve_allowed(cwd, ctx.config.roots)
        if not os.path.isdir(cwd):
            raise PcError("cwd inexistente: %s" % cwd, 400)
    bad = find_destructive(command)
    confirmed = body.get("confirm") is True
    if bad and not confirmed:
        raise PcError("comando bloqueado pelo padrao destrutivo %r; "
                      "reenvie com \"confirm\": true" % bad, 403)
    started = time.time()
    argv = powershell_argv(command)
    if cwd:
        # O cwd vai como prefixo do script: Set-Location antes do comando.
        argv = powershell_argv("Set-Location -LiteralPath '%s'; %s"
                               % (cwd.replace("'", "''"), command))
    result = ctx.runner(argv, timeout)
    timed_out = bool(getattr(result, "timed_out", False))
    out = {"ok": result.returncode == 0 and not timed_out,
           "returncode": result.returncode,
           "stdout": (result.stdout or "")[-8000:],
           "stderr": (result.stderr or "")[-8000:],
           "duration_s": round(time.time() - started, 3),
           "timed_out": timed_out,
           "destructive": bool(bad),
           "destructive_confirmed": bool(bad and confirmed)}
    ctx.audit.record("exec", {"command": command[:300], "cwd": cwd,
                              "timeout": timeout, "confirm": confirmed},
                     out["ok"], "rc=%s" % result.returncode,
                     out["duration_s"])
    return out


def pc_list_dir(ctx, query):
    path = query.get("path", [""])[0]
    full = resolve_allowed(path, ctx.config.roots)
    if not os.path.isdir(full):
        raise PcError("diretorio inexistente: %s" % path, 404)
    entries = []
    for name in sorted(os.listdir(full)):
        p = os.path.join(full, name)
        try:
            st = os.stat(p)
            entries.append({"name": name,
                            "type": "dir" if os.path.isdir(p) else "file",
                            "size": st.st_size,
                            "mtime": st.st_mtime})
        except OSError:
            continue
    ctx.audit.record("list_dir", {"path": path}, True,
                     "%d entradas" % len(entries))
    return {"ok": True, "path": full, "entries": entries}


def pc_read_file(ctx, query):
    path = query.get("path", [""])[0]
    full = resolve_allowed(path, ctx.config.roots)
    if not os.path.isfile(full):
        raise PcError("arquivo inexistente: %s" % path, 404)
    if os.path.getsize(full) > MAX_READ_BYTES:
        raise PcError("arquivo maior que %d bytes" % MAX_READ_BYTES, 413)
    with open(full, "rb") as f:
        raw = f.read()
    try:
        text = raw.decode("utf-8")
        encoding = "utf-8"
    except UnicodeDecodeError:
        text = base64.b64encode(raw).decode("ascii")
        encoding = "base64"
    ctx.audit.record("read_file", {"path": path}, True,
                     "%d bytes" % len(raw))
    return {"ok": True, "path": full, "size": len(raw),
            "encoding": encoding, "content": text}


def pc_write_file(ctx, body):
    path = body.get("path", "")
    full = resolve_allowed(path, ctx.config.roots)
    content = body.get("content", "")
    encoding = body.get("encoding", "utf-8")
    if encoding == "base64":
        raw = base64.b64decode(content)
    else:
        if not isinstance(content, str):
            raise PcError("content deve ser texto", 400)
        raw = content.encode("utf-8")
    if len(raw) > MAX_FILE_BYTES:
        raise PcError("arquivo maior que %d MB"
                      % (MAX_FILE_BYTES // (1024 * 1024)), 413)
    parent = os.path.dirname(full)
    if not os.path.isdir(parent):
        raise PcError("pasta pai inexistente: %s" % parent, 400)
    tmp = full + ".tmp-bridge-v3"
    with open(tmp, "wb") as f:
        f.write(raw)
    os.replace(tmp, full)
    ctx.audit.record("write_file", {"path": path}, True,
                     "%d bytes" % len(raw))
    return {"ok": True, "path": full, "size": len(raw)}


def pc_list_processes(ctx, query):
    """GET /pc/processes?filter=... -> lista normalizada."""
    _require_windows(ctx)
    result = ctx.runner(powershell_argv(PS_LIST_PROCESSES), 30)
    procs = []
    if result.returncode == 0 and (result.stdout or "").strip():
        try:
            data = json.loads(result.stdout)
            if isinstance(data, dict):
                data = [data]
            for item in data or []:
                procs.append({"name": item.get("Name"),
                              "pid": item.get("ProcessId"),
                              "command": item.get("CommandLine")})
        except ValueError:
            procs = []
    needle = (query.get("filter", [""])[0] or "").lower()
    if needle:
        procs = [p for p in procs
                 if needle in str(p.get("name") or "").lower()
                 or needle in str(p.get("command") or "").lower()]
    ctx.audit.record("list_processes", {"filter": needle}, True,
                     "%d processos" % len(procs))
    return {"ok": True, "processes": procs[:500], "count": len(procs)}


def pc_open(ctx, body):
    """POST /pc/open {path} — abre app/arquivo com o programa padrao."""
    _require_windows(ctx)
    path = body.get("path", "")
    full = resolve_allowed(path, ctx.config.roots)
    if not os.path.exists(full):
        raise PcError("caminho inexistente: %s" % path, 404)
    script = "Start-Process -LiteralPath '%s'" % full.replace("'", "''")
    result = ctx.runner(powershell_argv(script), 30)
    ok = result.returncode == 0
    ctx.audit.record("open", {"path": path}, ok,
                     "rc=%s" % result.returncode)
    return {"ok": ok, "path": full,
            "stderr": (result.stderr or "")[-2000:]}


def pc_screenshot(ctx, query):
    """GET /pc/screenshot?monitor=all|0|1... -> PNGs em screenshots/."""
    _require_windows(ctx)
    monitor = (query.get("monitor", ["all"])[0] or "all").lower()
    stamp = time.strftime("%Y%m%d-%H%M%S")
    shots = []
    if monitor == "all":
        paths = [os.path.join(ctx.config.shots_dir,
                              "shot-%s-%d.png" % (stamp, i))
                 for i in range(8)]
        result = ctx.runner(powershell_argv(PS_SCREENSHOT_ALL, paths), 60)
        if result.returncode != 0:
            raise PcError("screenshot falhou: %s"
                          % (result.stderr or "")[:300], 500)
        try:
            count = int((result.stdout or "0").strip().split()[-1])
        except ValueError:
            count = 0
        for i in range(count):
            if os.path.isfile(paths[i]):
                shots.append({"monitor": i, "path": paths[i],
                              "size": os.path.getsize(paths[i])})
    else:
        try:
            idx = int(monitor)
        except ValueError:
            raise PcError("monitor invalido: %s" % monitor, 400)
        if idx < 0 or idx > 15:
            raise PcError("monitor invalido: %s" % monitor, 400)
        out = os.path.join(ctx.config.shots_dir,
                           "shot-%s-%d.png" % (stamp, idx))
        result = ctx.runner(powershell_argv(PS_SCREENSHOT_ONE,
                                            [out, idx]), 60)
        if result.returncode != 0:
            raise PcError("screenshot falhou: %s"
                          % (result.stderr or "")[:300], 500)
        if os.path.isfile(out):
            shots.append({"monitor": idx, "path": out,
                          "size": os.path.getsize(out)})
    if not shots:
        raise PcError("nenhum monitor capturado", 500)
    ctx.audit.record("screenshot", {"monitor": monitor}, True,
                     "%d monitor(es)" % len(shots))
    return {"ok": True, "shots": shots}


def pc_input(ctx, body):
    """POST /pc/input {kind: key|text|mouse, ...} — LIGADO por padrao
    (decisao 4 do Joao, 2026-12-08); cada pedido exige "confirm": true."""
    _require_windows(ctx)
    if not ctx.config.input_enabled:
        raise PcError("entrada de mouse/teclado desligada no servidor "
                      "(BRIDGE_PC_INPUT_ENABLED=0)", 403)
    if body.get("confirm") is not True:
        raise PcError("entrada exige \"confirm\": true no pedido", 403)
    kind = body.get("kind", "")
    if kind == "text":
        text = body.get("text", "")
        if not isinstance(text, str) or not text:
            raise PcError("text vazio", 400)
        script = PS_SENDKEYS
        args = [sendkeys_escape(text)]
    elif kind == "key":
        key = str(body.get("key", "")).lower()
        mods = str(body.get("modifiers", "")).lower()
        seq = KEY_MAP.get(key)
        if seq is None and len(key) == 1:
            seq = sendkeys_escape(key)
        if seq is None:
            raise PcError("tecla desconhecida: %s" % key, 400)
        prefix = ""
        if "ctrl" in mods:
            prefix += "^"
        if "alt" in mods:
            prefix += "%"
        if "shift" in mods:
            prefix += "+"
        script = PS_SENDKEYS
        args = [prefix + seq]
    elif kind == "mouse":
        try:
            x = int(body.get("x"))
            y = int(body.get("y"))
        except (TypeError, ValueError):
            raise PcError("x/y invalidos", 400)
        button = str(body.get("button", "move")).lower()
        if button not in ("move", "left", "right", "double"):
            raise PcError("button invalido: %s" % button, 400)
        script = PS_MOUSE
        args = [x, y, button]
    else:
        raise PcError("kind invalido: %s" % kind, 400)
    result = ctx.runner(powershell_argv(script, args), 30)
    ok = result.returncode == 0
    ctx.audit.record("input", {"kind": kind}, ok,
                     "rc=%s" % result.returncode)
    if not ok:
        raise PcError("entrada falhou: %s" % (result.stderr or "")[:300], 500)
    return {"ok": True, "kind": kind}


def pc_emergency_stop(ctx, body):
    """POST /pc/emergency-stop {confirm: true, action: stop|clear}."""
    if body.get("confirm") is not True:
        raise PcError("parada de emergencia exige \"confirm\": true", 403)
    action = str(body.get("action", "stop")).lower()
    stop_path = os.path.join(ctx.config.bridge_dir, STOP_NAME)
    if action == "clear":
        try:
            os.remove(stop_path)
        except OSError:
            pass
        if ctx.manager is not None:
            ctx.manager.stopped = False
        ctx.audit.record("emergency_clear", {}, True, "")
        return {"ok": True, "action": "clear", "stopped": False}
    if action != "stop":
        raise PcError("action invalida: %s" % action, 400)
    terminated = []
    if ctx.manager is not None:
        ctx.manager.stopped = True
        terminated = ctx.manager.terminate_all().get("terminated", [])
    try:
        with open(stop_path, "w", encoding="utf-8") as f:
            json.dump({"ts": time.time(),
                       "reason": str(body.get("reason") or "")[:300],
                       "terminated": terminated}, f, ensure_ascii=False)
    except OSError:
        pass
    ctx.audit.record("emergency_stop", {"terminated": terminated}, True, "")
    return {"ok": True, "action": "stop", "stopped": True,
            "terminated": terminated}


def handle_pc_request(method, path, body, query, ctx):
    """Dispatcher puro de /pc/* -> (codigo_http, payload). Sem HTTP aqui,
    para ser testavel direto. `body` e dict (POST) ou {}."""
    try:
        if method == "GET" and path == "/pc/health":
            return 200, pc_health(ctx)
        if method == "POST" and path == "/pc/exec":
            return 200, pc_exec(ctx, body)
        if method == "GET" and path == "/pc/files":
            return 200, pc_list_dir(ctx, query)
        if method == "GET" and path == "/pc/file":
            return 200, pc_read_file(ctx, query)
        if method == "POST" and path == "/pc/file":
            return 200, pc_write_file(ctx, body)
        if method == "GET" and path == "/pc/processes":
            return 200, pc_list_processes(ctx, query)
        if method == "POST" and path == "/pc/open":
            return 200, pc_open(ctx, body)
        if method == "GET" and path == "/pc/screenshot":
            return 200, pc_screenshot(ctx, query)
        if method == "POST" and path == "/pc/input":
            return 200, pc_input(ctx, body)
        if method == "POST" and path == "/pc/emergency-stop":
            return 200, pc_emergency_stop(ctx, body)
        if method == "GET" and path == "/pc/audit":
            try:
                n = min(int(query.get("lines", ["100"])[0]), 500)
            except ValueError:
                n = 100
            return 200, {"ok": True, "audit": ctx.audit.tail(n)}
        return 404, {"ok": False, "error": "rota /pc/* desconhecida"}
    except PcError as e:
        ctx.audit.record("pc_error", {"path": path}, False, e.message)
        return e.code, {"ok": False, "error": e.message}
    except Exception as e:
        ctx.audit.record("pc_error", {"path": path}, False, str(e)[:200])
        return 500, {"ok": False, "error": "erro interno: %s" % e}
