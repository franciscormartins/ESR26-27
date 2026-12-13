"""Servidor do painel: API, proteções contra pedidos de outros sítios e ações."""
import http.client
import json
import tempfile
import threading
import unittest

from ott.ctl.backend import BackendError, LocalBackend
from ott.ctl.control import Orchestrator
from ott.ctl.plan import load_plan
from ott.ctl.report import render_status
from ott.ctl.web import do_action, make_server
from tests.support_ctl import write_mini


class RecordingOrchestrator(Orchestrator):
    """Regista as ações em vez de lançar processos."""

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.calls = []

    def _record(self, name, ids):
        for node_id in ids:
            self._spec(node_id)       # valida os ids como o orquestrador a sério
        self.calls.append((name, ids))

    def start(self, ids):
        self._record("start", ids)

    def stop(self, ids):
        self._record("stop", ids)

    def kill(self, ids):
        self._record("kill", ids)

    def up(self, **k):
        self.calls.append(("up", k))
        return list(self.plan.nodes)

    def down(self, **k):
        self.calls.append(("down",))

    def link_netem(self, a, ia, b, ib, **params):
        self.calls.append(("link_netem", a, ia, b, ib, params))


class WebTest(unittest.TestCase):
    def setUp(self):
        plan = load_plan(write_mini())
        self.orch = RecordingOrchestrator(plan, LocalBackend(plan), tempfile.mkdtemp(prefix="ottctl-web-"))
        self.server = make_server(self.orch, 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {"Host": f"127.0.0.1:{self.port}", **(headers or {})}
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data

    def post(self, payload, **headers):
        return self.request("POST", "/api/action", json.dumps(payload),
                            {"Content-Type": "application/json", **headers})

    def test_page_and_state(self):
        status, data = self.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn(b"OTT", data)
        status, data = self.request("GET", "/api/state")
        state = json.loads(data)
        self.assertEqual((status, state["scenario"], sorted(state["nodes"])), (200, "mini", ["A", "C", "S"]))
        self.assertEqual({n["health"] for n in state["nodes"].values()}, {"off"})
        self.assertEqual(self.request("GET", "/nada")[0], 404)

    def test_new_status_fields_and_stream_options_reach_the_page(self):
        import time
        flow = {"origin": "S", "flow": "filme_a", "active": True, "received": 10, "lost": 0, "late": 0, "rate": 20.0,
                "stalled": False, "loss_pct": 0, "jitter_ms": 1.0, "recovered": 3, "playout_ms": 60.0,
                "mode": "frag+fec"}
        report = {"origin": "S", "flow": "filme_a", "client": "C", "loss_pct": 1.5, "lost": 4, "jitter_ms": 2.0,
                  "frames": 100, "frames_lost": 1, "recovered": 3, "hops": 2, "age_s": 1.0}
        with open(self.orch.status_path("C"), "w") as f:
            json.dump({"ts": time.time(), "flows": [flow]}, f)
        with open(self.orch.status_path("S"), "w") as f:
            json.dump({"ts": time.time(), "reports": [report]}, f)
        self.orch.save(stream={"fec": True})
        state = json.loads(self.request("GET", "/api/state")[1])
        self.assertEqual(state["stream"], "fec")
        self.assertEqual(state["nodes"]["C"]["status"]["flows"], [flow])
        self.assertEqual(state["nodes"]["S"]["status"]["reports"], [report])
        text = render_status(self.orch.state())
        for wanted in ("extras: fec", "recup 3", "playout 60 ms", "Relatórios do recetor"):
            self.assertIn(wanted, text)
        page = self.request("GET", "/")[1]
        for wanted in (b"extrasTable", b"reportsTable", b'id="stream"'):
            self.assertIn(wanted, page)

    def test_video_stream_serves_the_clients_latest_frame(self):
        import os
        spec = next(n for n in self.orch.plan.nodes.values() if n.subscribe)
        flow = spec.subscribe[0]
        origin, _, name = flow.partition(":")
        path = self.orch.frame_path(spec.id, origin, name)
        os.makedirs(os.path.dirname(path))
        with open(path, "wb") as f:
            f.write(b"\xff\xd8JPEGFALSO\xff\xd9")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", f"/api/video?node={spec.id}&flow={flow}", headers={"Host": f"127.0.0.1:{self.port}"})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        self.assertIn("multipart/x-mixed-replace", resp.getheader("Content-Type"))
        self.assertIn(b"JPEGFALSO", resp.fp.read1(4096) if hasattr(resp.fp, "read1") else resp.read(60))
        conn.close()

    def test_video_rejects_unknown_nodes_and_flows(self):
        for q in ("node=../../etc&flow=S:x", "node=S&flow=S:x", "node=C&flow=../x:y", "node=C"):
            self.assertEqual(self.request("GET", "/api/video?" + q)[0], 404, q)
        self.assertEqual(self.request("GET", "/api/video?node=C&flow=S:x", headers={"Host": "evil.com"})[0], 403)

    def test_requests_for_another_host_are_refused(self):
        self.assertEqual(self.request("GET", "/api/state", headers={"Host": "evil.example.com"})[0], 403)
        self.assertEqual(self.post({"action": "down"}, Host="evil.example.com")[0], 403)
        self.assertEqual(self.orch.calls, [])

    def test_post_must_be_json(self):
        status, _ = self.request("POST", "/api/action", '{"action": "down"}', {"Content-Type": "text/plain"})
        self.assertEqual(status, 415)
        status, _ = self.request("POST", "/api/action", "não é json", {"Content-Type": "application/json"})
        self.assertEqual(status, 400)
        status, _ = self.request("POST", "/api/action", "[1]", {"Content-Type": "application/json"})
        self.assertEqual(status, 400)
        self.assertEqual(self.orch.calls, [])

    def test_actions_reach_the_orchestrator(self):
        self.assertEqual(self.post({"action": "kill", "node": "S"})[0], 200)
        self.assertEqual(self.post({"action": "stop", "nodes": ["A", "C"]})[0], 200)
        self.assertEqual(self.post({"action": "down"})[0], 200)
        self.assertEqual(self.orch.calls, [("kill", ["S"]), ("stop", ["A", "C"]), ("down",)])

    def test_router_actions_reach_the_orchestrator(self):
        seen = []
        self.orch.router_set = lambda name, up: seen.append((name, up))
        self.assertEqual(self.post({"action": "router_down", "node": "r4"})[0], 200)
        self.assertEqual(self.post({"action": "router_up", "node": "r4"})[0], 200)
        self.assertEqual(self.post({"action": "router_down"})[0], 400)
        self.assertEqual(seen, [("r4", False), ("r4", True)])

    def test_invalid_actions_are_errors_not_crashes(self):
        for payload in ({"action": "formatar"}, {"action": "kill"}, {"action": "kill", "nodes": "S"},
                        {"action": "kill", "node": "nao_existe"}, {"action": "netem", "node": "S"},
                        {"action": "link_netem", "a": "r1"}):
            with self.subTest(payload=payload):
                status, data = self.post(payload)
                self.assertEqual(status, 400)
                self.assertFalse(json.loads(data)["ok"])

    def test_link_netem_passes_the_parameters(self):
        status, _ = self.post({"action": "link_netem", "a": "r4", "ia": "eth1", "b": "r3", "ib": "eth2",
                               "delay": "30ms", "jitter": "", "loss": 5})
        self.assertEqual(status, 200)
        self.assertEqual(self.orch.calls[-1], ("link_netem", "r4", "eth1", "r3", "eth2",
                                               {"delay": "30ms", "jitter": None, "loss": "5", "rate": None}))

    def test_subscription_and_hop_actions_reach_the_orchestrator(self):
        calls = []
        self.orch.set_subscriptions = lambda node, subs: calls.append(("subs", node, subs))
        self.orch.reset_subscriptions = lambda: calls.append(("reset",))
        self.orch.hop_netem = lambda a, b, **p: calls.append(("hop_netem", a, b, p))
        self.orch.hop_clear = lambda a, b: calls.append(("hop_clear", a, b))
        self.orch.hop_set = lambda a, b, up: calls.append(("hop_set", a, b, up))
        for body in ({"action": "subs", "node": "C", "subs": ["S:filme_a"]}, {"action": "subs_reset"},
                     {"action": "hop_netem", "a": "S", "b": "A", "delay": "50ms"},
                     {"action": "hop_netem", "a": "S", "b": "A", "loss": "10"},
                     {"action": "hop_clear", "a": "S", "b": "A"}, {"action": "hop_set", "a": "S", "b": "A", "up": False}):
            self.assertEqual(self.post(body)[0], 200, body)
        self.assertEqual(calls, [("subs", "C", ["S:filme_a"]), ("reset",),
                                 ("hop_netem", "S", "A", {"delay": "50ms", "jitter": None, "loss": None, "rate": None}),
                                 ("hop_netem", "S", "A", {"delay": None, "jitter": None, "loss": "10", "rate": None}),
                                 ("hop_clear", "S", "A"), ("hop_set", "S", "A", False)])
        self.assertEqual(self.post({"action": "subs", "subs": []})[0], 400)          # falta o cliente
        self.assertEqual(self.post({"action": "hop_set", "a": "S"})[0], 400)         # falta o outro nó do troço

    def test_do_action_rejects_bad_node_lists(self):
        with self.assertRaises(BackendError):
            do_action(self.orch, {"action": "kill", "nodes": [1, 2]})


if __name__ == "__main__":
    unittest.main()
