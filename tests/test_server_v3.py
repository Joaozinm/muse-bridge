#!/usr/bin/env python3
"""Integracao do server.py v3 (sem claude de verdade): o Handler real numa porta
livre de 127.0.0.1, sessoes com um backend falso (processo Python que responde
init/assistant/result), rotas /sessions, legado e /pc/health.

Uso:  python -m unittest tests.test_server_v3
"""
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest import mock

os.environ.setdefault("BRIDGE_DIR", tempfile.mkdtemp(prefix="ponte-v3srv-"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import server  # noqa: E402
from bridge_v3_sessions import SubprocessClaudeBackend  # noqa: E402

FAKE = (
    "import sys, json\n"
    "print(json.dumps({'type':'system','subtype':'init','session_id':'fake-'+sys.argv[1],"
    "'model':'fake'}), flush=True)\n"
    "for line in sys.stdin:\n"
    "    obj = json.loads(line)\n"
    "    if obj.get('type') == 'user':\n"
    "        txt = obj['message']['content']\n"
    "        print(json.dumps({'type':'assistant','message':{'content':[{'type':'text',"
    "'text':'eco: '+txt}]}}), flush=True)\n"
    "        print(json.dumps({'type':'result','subtype':'success','is_error':False,"
    "'duration_ms':5,'total_cost_usd':0.25,'result':'ok','permission_denials':[]}), flush=True)\n"
)


class FakeBackend(SubprocessClaudeBackend):
    """Mesma interface do backend real; o processo e o script FAKE."""

    def spawn(self, session, model, resume):
        import subprocess
        return subprocess.Popen([sys.executable, "-u", "-c", FAKE, session.name],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, cwd=session.repo, text=True,
                                bufsize=1, encoding="utf-8", errors="replace")


def iso_future():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 30 * 86400))


class ServerV3Test(unittest.TestCase):
    def setUp(self):
        self.repo_a = tempfile.mkdtemp(prefix="repo-a-")
        self.repo_b = tempfile.mkdtemp(prefix="repo-b-")
        self.p = [mock.patch.object(server.MANAGER, "backend_factory", lambda _n: FakeBackend()),
                  mock.patch.object(server, "query_auth_status",
                                    lambda: (True, iso_future(), None))]
        for x in self.p:
            x.start()
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = "http://127.0.0.1:%d" % self.httpd.server_address[1]

    def tearDown(self):
        for name in list(server.MANAGER.names()):
            if name != server.DEFAULT_SESSION:
                server.MANAGER.delete(name)
        self.httpd.shutdown()
        self.httpd.server_close()
        for x in self.p:
            x.stop()

    def http(self, method, path, body=None):
        req = urllib.request.Request(self.url + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                ctype = r.headers.get("Content-Type", "")
                return r.status, (json.loads(raw) if "json" in ctype else raw.decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    def wait(self, fn, timeout=10):
        t0 = time.time()
        while time.time() - t0 < timeout:
            v = fn()
            if v:
                return v
            time.sleep(0.05)
        self.fail("condicao nao atingida em %ss" % timeout)

    def create(self, name, repo):
        code, out = self.http("POST", "/sessions", {"name": name, "repo": repo})
        self.assertEqual(code, 200, out)
        self.wait(lambda: self.http("GET", "/sessions/%s/status" % name)[1]["session_id"]
                  == "fake-" + name)
        return out

    def test_duas_sessoes_isoladas_com_turno_completo(self):
        self.create("alfa", self.repo_a)
        self.create("beta", self.repo_b)
        code, out = self.http("GET", "/sessions")
        self.assertTrue({"alfa", "beta"} <= {s["name"] for s in out["sessions"]})
        code, out = self.http("POST", "/sessions/alfa/send", {"text": "oi alfa"})
        self.assertEqual(code, 200, out)
        self.assertEqual(out["session"], "alfa")
        st = self.wait(lambda: (lambda s: s if not s["turn_in_flight"] and s["last_turn"]
                                else None)(self.http("GET", "/sessions/alfa/status")[1]))
        self.assertEqual(st["last_turn"]["outcome"], "concluido")
        self.assertAlmostEqual(st["last_turn"]["cost_turn_usd"], 0.25)
        self.assertEqual(st["repo"], os.path.abspath(self.repo_a))
        ev_a = self.http("GET", "/sessions/alfa/events?since=0&timeout=0")[1]["events"]
        ev_b = self.http("GET", "/sessions/beta/events?since=0&timeout=0")[1]["events"]
        self.assertIn("result", [e["type"] for e in ev_a])
        self.assertEqual([e["type"] for e in ev_b], ["system"], "beta so viu o proprio init")
        turns_b = self.http("GET", "/sessions/beta/turns")[1]["turns"]
        self.assertEqual(turns_b, [])
        # arquivos proprios por sessao
        d = os.path.join(server.BRIDGE_DIR, "sessions", "alfa")
        self.assertTrue(os.path.isfile(os.path.join(d, "events.jsonl")))
        with open(os.path.join(d, "state.json"), encoding="utf-8") as f:
            self.assertEqual(json.load(f)["session_id"], "fake-alfa")

    def test_restart_de_uma_nao_derruba_a_outra(self):
        self.create("alfa", self.repo_a)
        self.create("beta", self.repo_b)
        pid_b = server.MANAGER.get("beta").proc.pid
        code, out = self.http("POST", "/sessions/alfa/restart", {})
        self.assertEqual((code, out["session"]), (200, "alive"), out)
        self.assertTrue(self.http("GET", "/sessions/beta/status")[1]["alive"])
        self.assertEqual(server.MANAGER.get("beta").proc.pid, pid_b)

    def test_validacao_e_limites(self):
        self.create("alfa", self.repo_a)
        cases = [({"name": "alfa", "repo": self.repo_a}, "ja existe"),
                 ({"name": "Nome Ruim!", "repo": self.repo_a}, "invalido"),
                 ({"name": "gama", "repo": os.path.join(self.repo_a, "nao-existe")}, "diretorio"),
                 ({"name": "gama", "repo": self.repo_a, "model": "gpt"}, "model invalido")]
        for body, msg in cases:
            code, out = self.http("POST", "/sessions", body)
            self.assertEqual(code, 400, body)
            self.assertIn(msg, out["error"], body)
        self.assertEqual(self.http("GET", "/sessions/nada/status")[0], 404)
        self.assertEqual(self.http("POST", "/sessions/nada/send", {"text": "x"})[0], 404)
        with mock.patch.object(server.MANAGER, "max_sessions", len(server.MANAGER.names())):
            code, out = self.http("POST", "/sessions", {"name": "gama", "repo": self.repo_b})
            self.assertEqual(code, 400)
            self.assertIn("limite", out["error"])

    def test_delete_mantem_jsonl_e_protege_a_default(self):
        self.create("alfa", self.repo_a)
        code, out = self.http("DELETE", "/sessions/default")
        self.assertEqual(code, 400, out)
        code, out = self.http("DELETE", "/sessions/alfa")
        self.assertEqual((code, out["deleted"]), (200, "alfa"))
        self.assertNotIn("alfa", server.MANAGER.names())
        self.assertTrue(os.path.isfile(os.path.join(server.BRIDGE_DIR, "sessions", "alfa",
                                                    "events.jsonl")))
        self.assertEqual(self.http("DELETE", "/sessions/alfa")[0], 404)

    def test_legado_health_transcript_e_pc(self):
        code, out = self.http("GET", "/health")
        self.assertEqual((code, out["ok"], out["version"]), (200, True, "3"))
        self.assertIn("default", out["sessions"])
        self.assertIn("session", out)
        code, st = self.http("GET", "/status")
        self.assertEqual(code, 200)
        self.assertNotIn("name", st, "/status legado no formato da v2")
        self.assertEqual(st["repo"], server.default_session().repo)
        code, html = self.http("GET", "/transcript")
        self.assertEqual(code, 200)
        self.assertIn("<select", html)
        code, out = self.http("GET", "/pc/health")
        self.assertEqual(code, 200)
        self.assertTrue(out["input_enabled"], "decisao 4: input ligado por padrao")
        self.assertIn(os.path.abspath(os.path.expanduser("~")), out["roots"])


if __name__ == "__main__":
    unittest.main()
