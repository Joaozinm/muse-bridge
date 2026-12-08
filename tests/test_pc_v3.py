#!/usr/bin/env python3
"""Testes de /pc/* da ponte v3 (Linux, com runner falso).

Roda com:  cd ~/workspace/bridge-v3 && python3 -m unittest discover -s tests -t . -v
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bridge_v3_pc import (PcConfig, PcContext, AuditLog, PcError,
                          handle_pc_request, find_destructive,
                          sendkeys_escape, KEY_MAP)
from bridge_v3_sessions import SessionManager, SessionError


class FakeResult:
    def __init__(self, returncode=0, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        self.timed_out = False


class FakeRunner:
    """Registra argv; pode criar arquivos .png citados (screenshot)."""

    def __init__(self, result=None, make_pngs=False):
        self.calls = []
        self.result = result or FakeResult()
        self.make_pngs = make_pngs

    def __call__(self, argv, timeout):
        self.calls.append((list(argv), timeout))
        if self.make_pngs:
            for a in argv:
                if isinstance(a, str) and a.endswith(".png"):
                    with open(a, "wb") as f:
                        f.write(b"\x89PNG\r\n\x1a\nfake")
        return self.result


class FakeManager:
    def __init__(self):
        self.stopped = False
        self.terminated = False

    def terminate_all(self):
        self.terminated = True
        return {"ok": True, "terminated": ["default", "mmorpg"]}


class PcTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bridge-v3-pc-")
        self.roots = [os.path.join(self.tmp, "home")]
        os.makedirs(self.roots[0])
        self.audit = AuditLog(self.tmp)
        self.runner = FakeRunner()
        self.config = PcConfig(self.tmp, roots=self.roots,
                               input_enabled=False, allow_non_windows=True)
        self.ctx = PcContext(self.config, self.audit,
                             manager=FakeManager(), runner=self.runner)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def call(self, method, path, body=None, query=None):
        return handle_pc_request(method, path, body or {},
                                 query or {}, self.ctx)

    def test_health(self):
        code, out = self.call("GET", "/pc/health")
        self.assertEqual(code, 200)
        self.assertTrue(out["ok"])
        self.assertFalse(out["input_enabled"])

    def test_exec_ok_and_audited(self):
        code, out = self.call("POST", "/pc/exec",
                              {"command": "Get-Date", "cwd": self.roots[0]})
        self.assertEqual(code, 200)
        self.assertTrue(out["ok"])
        self.assertEqual(out["returncode"], 0)
        argv = self.runner.calls[0][0]
        self.assertIn("powershell", argv[0])
        self.assertIn("$ErrorActionPreference = \"Continue\"", argv[-1])
        self.assertNotIn("Stop", argv[-1].split("=")[1][:10])
        entries = self.audit.tail(10)
        self.assertEqual(entries[-1]["action"], "exec")
        self.assertTrue(entries[-1]["ok"])

    def test_exec_destructive_blocked_without_confirm(self):
        code, out = self.call(
            "POST", "/pc/exec",
            {"command": "Remove-Item -Recurse C:\\temp\\x"})
        self.assertEqual(code, 403)
        self.assertIn("destrutivo", out["error"])
        self.assertEqual(len(self.runner.calls), 0)

    def test_exec_destructive_allowed_with_confirm(self):
        code, out = self.call(
            "POST", "/pc/exec",
            {"command": "Remove-Item -Recurse C:\\temp\\x",
             "confirm": True})
        self.assertEqual(code, 200)
        self.assertTrue(out["destructive"])
        self.assertTrue(out["destructive_confirmed"])

    def test_exec_timeout_capped(self):
        self.call("POST", "/pc/exec",
                  {"command": "Start-Sleep 1", "timeout": 99999})
        self.assertEqual(self.runner.calls[0][1], 300)

    def test_exec_cwd_outside_roots_blocked(self):
        code, out = self.call("POST", "/pc/exec",
                              {"command": "dir", "cwd": "/etc"})
        self.assertEqual(code, 403)

    def test_find_destructive_patterns(self):
        self.assertIsNotNone(find_destructive("rd /s C:\\x"))
        self.assertIsNotNone(find_destructive("Format-Volume -DriveLetter D"))
        self.assertIsNotNone(find_destructive("shutdown /s /t 0"))
        self.assertIsNone(find_destructive("Get-ChildItem C:\\projects"))
        self.assertIsNone(find_destructive("git status"))

    def test_file_write_read_list_inside_roots(self):
        path = os.path.join(self.roots[0], "nota.txt")
        code, out = self.call("POST", "/pc/file",
                              {"path": path, "content": "ola v3"})
        self.assertEqual(code, 200)
        code, out = self.call("GET", "/pc/file", query={"path": [path]})
        self.assertEqual(code, 200)
        self.assertEqual(out["content"], "ola v3")
        code, out = self.call("GET", "/pc/files",
                              query={"path": [self.roots[0]]})
        self.assertEqual(code, 200)
        self.assertEqual([e["name"] for e in out["entries"]],
                         ["nota.txt"])

    def test_file_outside_roots_blocked(self):
        for p in ["/etc/passwd", "C:\\Windows\\System32\\x.txt",
                  os.path.join(self.tmp, "fora.txt")]:
            code, out = self.call("POST", "/pc/file",
                                  {"path": p, "content": "x"})
            self.assertEqual(code, 403, p)

    def test_list_processes_with_filter(self):
        procs = [{"Name": "python.exe", "ProcessId": 1,
                  "CommandLine": "python server.py"},
                 {"Name": "notepad.exe", "ProcessId": 2,
                  "CommandLine": "notepad.exe"}]
        self.runner.result = FakeResult(
            stdout=json.dumps(procs))
        code, out = self.call("GET", "/pc/processes",
                              query={"filter": ["python"]})
        self.assertEqual(code, 200)
        self.assertEqual(out["count"], 1)
        self.assertEqual(out["processes"][0]["name"], "python.exe")

    def test_screenshot_all_with_fake_runner(self):
        self.runner.make_pngs = True
        self.runner.result = FakeResult(stdout="2\n")
        code, out = self.call("GET", "/pc/screenshot",
                              query={"monitor": ["all"]})
        self.assertEqual(code, 200)
        self.assertEqual(len(out["shots"]), 2)
        for shot in out["shots"]:
            self.assertTrue(os.path.isfile(shot["path"]))

    def test_input_enabled_by_default_decision_4(self):
        # Decisao 4 do Joao (2026-12-08): mouse/teclado LIGADO por padrao.
        with mock.patch.dict(os.environ, {}, clear=True):
            cfg = PcConfig(self.tmp, roots=self.roots,
                           allow_non_windows=True)
            self.assertTrue(cfg.input_enabled)
        with mock.patch.dict(os.environ,
                             {"BRIDGE_PC_INPUT_ENABLED": "0"}, clear=True):
            cfg = PcConfig(self.tmp, roots=self.roots,
                           allow_non_windows=True)
            self.assertFalse(cfg.input_enabled)

    def test_input_disabled_by_default_then_enabled(self):
        code, out = self.call("POST", "/pc/input",
                              {"kind": "key", "key": "enter",
                               "confirm": True})
        self.assertEqual(code, 403)
        self.ctx.config.input_enabled = True
        code, out = self.call("POST", "/pc/input",
                              {"kind": "key", "key": "enter"})
        self.assertEqual(code, 403)
        code, out = self.call("POST", "/pc/input",
                              {"kind": "key", "key": "enter",
                               "confirm": True})
        self.assertEqual(code, 200)
        self.assertEqual(out["kind"], "key")

    def test_sendkeys_escape_and_key_map(self):
        self.assertEqual(sendkeys_escape("a+b"), "a{+}b")
        self.assertEqual(KEY_MAP["enter"], "{ENTER}")
        self.assertEqual(KEY_MAP["f5"], "{F5}")

    def test_emergency_stop_and_clear(self):
        code, out = self.call("POST", "/pc/emergency-stop",
                              {"confirm": True, "action": "stop",
                               "reason": "teste"})
        self.assertEqual(code, 200)
        self.assertTrue(out["stopped"])
        self.assertEqual(out["terminated"], ["default", "mmorpg"])
        self.assertTrue(self.ctx.manager.terminated)
        self.assertTrue(os.path.isfile(
            os.path.join(self.tmp, "emergency-stop.json")))
        code, out = self.call("POST", "/pc/emergency-stop",
                              {"confirm": True, "action": "clear"})
        self.assertEqual(code, 200)
        self.assertFalse(out["stopped"])
        self.assertFalse(os.path.isfile(
            os.path.join(self.tmp, "emergency-stop.json")))

    def test_emergency_stop_requires_confirm(self):
        code, out = self.call("POST", "/pc/emergency-stop",
                              {"action": "stop"})
        self.assertEqual(code, 403)

    def test_audit_endpoint(self):
        self.call("POST", "/pc/exec", {"command": "Get-Date"})
        code, out = self.call("GET", "/pc/audit", query={"lines": ["5"]})
        self.assertEqual(code, 200)
        self.assertTrue(any(e["action"] == "exec" for e in out["audit"]))

    def test_stopped_manager_refuses_new_sessions(self):
        # Integracao minima sessoes + parada de emergencia.
        backend = _RecordingBackend()
        mgr = SessionManager(os.path.join(self.tmp, "bridge"),
                             lambda _n: backend, max_sessions=2)
        repo = os.path.join(self.tmp, "repo")
        os.makedirs(repo)
        mgr.create("default", repo)
        ctx = PcContext(self.config, self.audit, manager=mgr,
                        runner=self.runner)
        code, out = handle_pc_request("POST", "/pc/emergency-stop",
                                      {"confirm": True}, {}, ctx)
        self.assertEqual(code, 200)
        with self.assertRaises(SessionError):
            mgr.create("mmorpg", repo)
        mgr.terminate_all()


class _RecordingBackend:
    def spawn(self, session, model, resume):
        import io
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, cwd=session.repo)
        return proc

    def write(self, proc, obj):
        return True

    def alive(self, proc):
        return proc is not None and proc.poll() is None

    def terminate(self, proc):
        try:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)
        except Exception:
            pass


if __name__ == "__main__":
    unittest.main()
