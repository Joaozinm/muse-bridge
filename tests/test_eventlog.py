#!/usr/bin/env python3
"""Testes de unidade do log de eventos (F11, F12): leitura so do fim,
parciais fora do arquivo principal, rotacao que renomeia (nunca apaga),
trava de rotacao (D5) e lacuna no /events.

Uso:  python -m unittest tests.test_eventlog
"""
import hashlib
import json
import os
import sys
import tempfile
import unittest

os.environ["BRIDGE_DIR"] = tempfile.mkdtemp(prefix="ponte-unit-")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import server  # noqa: E402

S = server.default_session()  # v3: o estado da v2 vive na sessao default


def sha(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


class EventLogTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ponte-log-")
        self.saved = (S.jsonl_path, S.partial_path, S.hold_path,
                      server.ROTATE_BYTES, server.MAX_EVENTS, S.next_seq)
        S.jsonl_path = os.path.join(self.dir, "events.jsonl")
        S.partial_path = os.path.join(self.dir, "events-partial.jsonl")
        S.hold_path = os.path.join(self.dir, "rotation-hold.json")
        S._file_size.clear()
        S._hold_logged.clear()
        with S.events_lock:
            del S.events[:]
        S.next_seq = 1

    def tearDown(self):
        (S.jsonl_path, S.partial_path, S.hold_path,
         server.ROTATE_BYTES, server.MAX_EVENTS, S.next_seq) = self.saved
        S._file_size.clear()
        with S.events_lock:
            del S.events[:]

    def write(self, path, seqs, kind="assistant", pad=0):
        with open(path, "a", encoding="utf-8") as f:
            for s in seqs:
                f.write(json.dumps({"type": kind, "seq": s, "x": "y" * pad}) + "\n")

    def test_tail_lines_atravessa_blocos(self):
        self.write(S.jsonl_path, range(1, 1001), pad=37)
        got = server.tail_lines(S.jsonl_path, 10, block=64)
        self.assertEqual([json.loads(l)["seq"] for l in got], list(range(991, 1001)))
        self.assertEqual(len(server.tail_lines(S.jsonl_path, 5000)), 1000)
        self.assertEqual(server.tail_lines(os.path.join(self.dir, "nada"), 5), [])

    def test_replay_junta_principal_e_parciais(self):
        server.MAX_EVENTS = 50
        main = [s for s in range(1, 201) if s % 3]
        part = [s for s in range(1, 201) if not s % 3]
        self.write(S.jsonl_path, main)
        self.write(S.partial_path, part, kind="stream_event")
        n = S.replay_jsonl()
        self.assertEqual(n, 50)
        self.assertEqual([e["seq"] for e in S.events], list(range(151, 201)))
        self.assertEqual(S.next_seq, 201)

    def test_parcial_vai_para_arquivo_proprio(self):
        S.push_event({"type": "stream_event", "event": {"type": "content_block_delta"}})
        S.push_event({"type": "assistant", "message": {}})
        with open(S.partial_path) as f:
            self.assertEqual([json.loads(l)["seq"] for l in f], [1])
        with open(S.jsonl_path) as f:
            self.assertEqual([json.loads(l)["seq"] for l in f], [2])
        self.assertEqual([e["seq"] for e in S.events], [1, 2], "memoria tem os dois")

    def test_rotacao_renomeia_sem_perder(self):
        server.ROTATE_BYTES = 10_000
        self.write(S.jsonl_path, range(1, 101), pad=100)  # ~13 KB
        before = sha(S.jsonl_path)
        S.next_seq = 101
        S.push_event({"type": "result"})
        rotated = [f for f in os.listdir(self.dir) if f.startswith("events-2")]
        self.assertEqual(len(rotated), 1, os.listdir(self.dir))
        with open(os.path.join(self.dir, rotated[0])) as f:
            seqs = [json.loads(l)["seq"] for l in f]
        self.assertEqual(seqs, list(range(1, 102)), "tudo, inclusive o evento novo")
        self.assertNotEqual(before, sha(os.path.join(self.dir, rotated[0])))
        self.assertFalse(os.path.exists(S.jsonl_path))
        S.push_event({"type": "result"})
        with open(S.jsonl_path) as f:
            self.assertEqual([json.loads(l)["seq"] for l in f], [102])

    def test_trava_suspende_a_rotacao(self):
        server.ROTATE_BYTES = 10_000
        self.write(S.jsonl_path, range(1, 101), pad=100)
        with open(S.hold_path, "w") as f:
            f.write("{}")
        S.next_seq = 101
        S.push_event({"type": "result"})
        self.assertEqual(sorted(os.listdir(self.dir)),
                         ["events.jsonl", "rotation-hold.json"])
        with open(S.jsonl_path) as f:
            self.assertEqual(len(f.readlines()), 101)

    def test_lacuna(self):
        server.MAX_EVENTS = 10
        for _ in range(30):
            S.push_event({"type": "assistant"})
        out, info = S.events_since(5)
        self.assertTrue(info["gap"])
        self.assertEqual(info["first_seq"], 21)
        self.assertEqual(len(out), 10)
        out, info = S.events_since(20)
        self.assertFalse(info["gap"])
        out, info = S.events_since(25)
        self.assertFalse(info["gap"])
        self.assertEqual([e["seq"] for e in out], list(range(26, 31)))


if __name__ == "__main__":
    unittest.main()
