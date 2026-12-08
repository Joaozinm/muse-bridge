#!/usr/bin/env python3
"""Testes do gerenciador de sessoes v3 (Linux, sem claude de verdade).

Roda com:  cd ~/workspace/bridge-v3 && python3 -m unittest discover -s tests -t . -v
"""

import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bridge_v3_sessions import (Session, SessionManager, SessionError,
                                validate_session_name)
from bridge_v3_transcript import render_transcript_html


class RecordingStdin:
    def __init__(self):
        self.lines = []

    def write(self, s):
        self.lines.append(s)
        return len(s)

    def flush(self):
        pass


class DummyProc:
    """Processo falso com stdout real (pipe) para o reader da sessao."""

    def __init__(self):
        self.r, self.w = os.pipe()
        self.stdout = os.fdopen(self.r, "r", encoding="utf-8",
                                errors="replace")
        self._wfile = os.fdopen(self.w, "w", encoding="utf-8")
        self.stdin = RecordingStdin()
        self._poll = None
        self.terminated = False

    def poll(self):
        return self._poll

    def send_line(self, line):
        self._wfile.write(line + "\n")
        self._wfile.flush()

    def send_event(self, ev):
        self.send_line(json.dumps(ev, ensure_ascii=False))

    def close_write(self):
        try:
            self._wfile.close()
        except Exception:
            pass


class FakeBackend:
    def __init__(self):
        self.spawned = []
        self.terminated = []

    def spawn(self, session, model, resume):
        proc = DummyProc()
        self.spawned.append((session.name, model, resume, proc))
        return proc

    def write(self, proc, obj):
        proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
        proc.stdin.flush()
        return True

    def alive(self, proc):
        return proc is not None and proc.poll() is None

    def terminate(self, proc):
        self.terminated.append(proc)
        proc._poll = 0
        proc.terminated = True
        proc.close_write()
        try:
            proc.stdout.close()
        except Exception:
            pass


def wait_until(cond, timeout=5.0, step=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(step)
    return cond()


class SessionManagerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bridge-v3-test-")
        self.repo_a = os.path.join(self.tmp, "repo-a")
        self.repo_b = os.path.join(self.tmp, "repo-b")
        os.makedirs(self.repo_a)
        os.makedirs(self.repo_b)
        self.backend = FakeBackend()
        self.mgr = SessionManager(os.path.join(self.tmp, "bridge"),
                                  lambda _name: self.backend,
                                  max_sessions=4)

    def tearDown(self):
        try:
            self.mgr.terminate_all()
        except Exception:
            pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_create_two_sessions_events_are_isolated(self):
        d = self.mgr.ensure_default(self.repo_a)
        m = self.mgr.create("mmorpg", self.repo_b)
        mproc = self.backend.spawned[-1][3]
        mproc.send_event({"type": "assistant",
                          "message": {"role": "assistant", "content": [
                              {"type": "text", "text": "ola mmorpg"}]}})
        self.assertTrue(wait_until(lambda: len(m.events) >= 1))
        self.assertEqual(len(d.events), 0)
        self.assertEqual(m.events[0]["seq"], 1)
        # JSONL proprio por sessao; a default ainda nao tem arquivo.
        self.assertTrue(os.path.isfile(m.jsonl_path))
        self.assertFalse(os.path.exists(d.jsonl_path))

    def test_restart_one_does_not_kill_the_other(self):
        d = self.mgr.ensure_default(self.repo_a)
        m = self.mgr.create("mmorpg", self.repo_b)
        dproc = self.backend.spawned[0][3]
        mproc_old = self.backend.spawned[-1][3]
        self.mgr.restart("mmorpg")
        self.assertIs(m.proc, self.backend.spawned[-1][3])
        self.assertIsNot(m.proc, mproc_old)
        self.assertTrue(mproc_old.terminated)
        self.assertIs(d.proc, dproc)
        self.assertIsNone(dproc.poll())

    def test_legacy_resolves_to_default(self):
        d = self.mgr.ensure_default(self.repo_a)
        self.assertIs(self.mgr.get(None), d)
        self.assertIs(self.mgr.get(""), d)
        self.assertIs(self.mgr.resolve(None), d)
        self.assertIsNone(self.mgr.get("inexistente"))

    def test_invalid_and_duplicate_names(self):
        self.mgr.ensure_default(self.repo_a)
        for bad in ["", "a b", "a/b", "a" * 33, "nootrie!"]:
            with self.assertRaises(SessionError, msg=bad):
                self.mgr.create(bad, self.repo_a)
        with self.assertRaises(SessionError):
            self.mgr.create("default", self.repo_b)
        self.assertEqual(validate_session_name("Nootrie"), "nootrie")

    def test_max_sessions(self):
        mgr = SessionManager(os.path.join(self.tmp, "bridge2"),
                             lambda _name: FakeBackend(), max_sessions=2)
        mgr.create("a", self.repo_a)
        mgr.create("b", self.repo_b)
        with self.assertRaises(SessionError):
            mgr.create("c", self.repo_a)
        mgr.terminate_all()

    def test_send_opens_turn_and_result_closes_it(self):
        m = self.mgr.create("mmorpg", self.repo_b)
        mproc = self.backend.spawned[-1][3]
        out = self.mgr.send("mmorpg", "brief de teste")
        self.assertTrue(out["ok"])
        self.assertEqual(out["brief_id"], 1)
        stdin_text = "".join(mproc.stdin.lines)
        self.assertIn("brief de teste", stdin_text)
        self.assertIsNotNone(m.cur_turn)
        mproc.send_event({"type": "result", "subtype": "success",
                          "is_error": False, "duration_ms": 120,
                          "total_cost_usd": 0.42, "result": "feito",
                          "permission_denials": []})
        self.assertTrue(wait_until(lambda: m.cur_turn is None))
        self.assertEqual(m.turns[-1]["cost_turn_usd"], 0.42)
        self.assertEqual(m.turns[-1]["denials_count"], 0)

    def test_control_request_pending_and_respond(self):
        m = self.mgr.create("mmorpg", self.repo_b)
        mproc = self.backend.spawned[-1][3]
        mproc.send_event({"type": "control_request", "request_id": "r1",
                          "request": {"subtype": "can_use_tool"}})
        self.assertTrue(wait_until(lambda: len(m.pending_snapshot()) == 1))
        self.assertTrue(m.respond_to_control("r1", {"behavior": "allow"}))
        self.assertEqual(m.pending_snapshot(), [])
        self.assertIn("control_response",
                      "".join(mproc.stdin.lines))

    def test_delete_keeps_jsonl_on_disk(self):
        m = self.mgr.create("mmorpg", self.repo_b)
        mproc = self.backend.spawned[-1][3]
        mproc.send_event({"type": "user",
                          "message": {"role": "user", "content": "x"}})
        self.assertTrue(wait_until(lambda: len(m.events) >= 1))
        jsonl = m.jsonl_path
        self.mgr.delete("mmorpg")
        self.assertIsNone(self.mgr.get("mmorpg"))
        self.assertTrue(os.path.isfile(jsonl))
        self.assertGreater(os.path.getsize(jsonl), 0)

    def test_switch_repo(self):
        m = self.mgr.create("mmorpg", self.repo_b)
        old_proc = m.proc
        self.mgr.switch_repo("mmorpg", self.repo_a)
        self.assertEqual(m.repo, self.repo_a)
        self.assertTrue(old_proc.terminated)
        self.assertIsNot(m.proc, old_proc)

    def test_registry_persists_and_loads(self):
        self.mgr.ensure_default(self.repo_a)
        self.mgr.create("mmorpg", self.repo_b, model="claude-opus-5-5")
        reg = self.mgr.load_registry()
        names = sorted(r["name"] for r in reg)
        self.assertEqual(names, ["default", "mmorpg"])
        by_name = {r["name"]: r for r in reg}
        self.assertEqual(by_name["mmorpg"]["model"], "claude-opus-5-5")

    def test_events_since_gap(self):
        s = Session("gap", self.repo_a, os.path.join(self.tmp, "bridge"),
                    max_events=3)
        for i in range(5):
            s.push_event({"type": "user", "message": {"content": str(i)}})
        out, info = s.events_since(1)
        self.assertTrue(info["gap"])
        self.assertEqual(info["first_seq"], 3)
        self.assertEqual([e["seq"] for e in out], [3, 4, 5])

    def test_transcript_has_session_selector(self):
        self.mgr.ensure_default(self.repo_a)
        self.mgr.create("mmorpg", self.repo_b)
        html = render_transcript_html(self.mgr.list_sessions(), "default")
        self.assertIn('<select id="sess">', html)
        self.assertIn('value="mmorpg"', html)
        self.assertIn("/sessions/", html)
        self.assertIn('id="sess"', html)
        self.assertIn("sess&atilde;o", html)


if __name__ == "__main__":
    unittest.main()
