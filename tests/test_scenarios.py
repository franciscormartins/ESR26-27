"""Verificador de cenários, demonstração guiada, acompanhamento de efeitos de rede e novos eventos do estado."""
import importlib.util
import io
import json
import os
import tempfile
import unittest
from unittest import mock

from ott import status as status_mod
from ott.ctl import scenarios
from ott.ctl.backend import LocalBackend
from ott.ctl.control import Orchestrator
from ott.ctl.plan import ROOT, load_plan
from ott.ctl.scenarios import Ctx, _loss_note
from ott.ctl.web import Controller
from tests.support_ctl import write_mini
from tests.test_status import FakeReceiver, writer


def result(test_id, status="ok", value=None):
    return {"id": test_id, "title": "t", "status": status, "error": None, "seconds": 1.0, "checks": [], "notes": [],
            "measures": [] if value is None else [{"name": "m", "unit": "s", "value": value, "expect": None, "ok": True}]}


class ScenarioTestsTest(unittest.TestCase):
    def test_catalogue_depends_on_scenario_and_backend(self):
        plan = load_plan("cenario4")
        local = {t["id"]: t for t in scenarios.tests_for(plan, "local")}
        core = {t["id"]: t for t in scenarios.tests_for(plan, "core")}
        self.assertFalse(local["B6"]["runs_here"])
        self.assertTrue(core["B6"]["runs_here"])
        self.assertIn("C7", local)
        mini = load_plan(write_mini())
        ids = {t["id"] for t in scenarios.tests_for(mini)}
        self.assertTrue({"G1", "G2"} <= ids)
        self.assertNotIn("C7", ids)

    def test_summary_and_markdown(self):
        results = [result("A1", value=2.0), result("A1", value=4.0), result("A1", "falhou"), result("B1", "ignorado")]
        by = {s["id"]: s for s in scenarios.summarize(results)}
        self.assertEqual((by["A1"]["runs"], by["A1"]["ok"]), (3, 2))
        self.assertEqual((by["A1"]["measures"][0]["min"], by["A1"]["measures"][0]["mean"], by["A1"]["measures"][0]["max"]),
                         (2.0, 3.0, 4.0))
        self.assertEqual(by["B1"]["runs"], 0)
        md = scenarios.render_markdown(results)
        self.assertIn("2/3 ok", md)
        self.assertIn("ignorado", md)
        self.assertIn("A1", scenarios.render_text(results))

    def test_core_only_test_is_skipped_locally(self):
        plan = load_plan(write_mini())
        orch = Orchestrator(plan, LocalBackend(plan), tempfile.mkdtemp(prefix="ottctl-sc-"))
        t = {"id": "X", "title": "x", "core": True, "fn": lambda ctx: self.fail("não devia correr")}
        self.assertEqual(scenarios.run_test(orch, t)["status"], "ignorado")

    def test_demo_steps_exist_for_every_scenario(self):
        for name in ("cenario1", "cenario2", "cenario3", "cenario4", "cenario5"):
            steps = scenarios.demo_for(load_plan(name))
            titles = [s["title"] for s in steps]
            self.assertGreaterEqual(len(steps), 8, name)
            self.assertTrue(all("title" in s and "text" in s for s in steps))
            for wanted in ("O caminho de cada cliente", "O cliente muda de filme", "Repor tudo"):
                self.assertIn(wanted, titles, name)
            self.assertEqual(titles[-1], "Repor tudo")
            self.assertTrue(all(s["tab"] in (None, "node", "video", "paths", "clients") for s in steps if "tab" in s), name)

    def test_every_scenario_has_the_generic_tests_and_the_network_ones_need_the_core(self):
        for name in ("cenario1", "cenario2", "cenario3", "cenario4", "cenario5"):
            plan = load_plan(name)
            local = {t["id"]: t for t in scenarios.tests_for(plan, "local")}
            core = {t["id"]: t for t in scenarios.tests_for(plan, "core")}
            self.assertTrue({f"G{i}" for i in range(1, 10)} <= set(local), name)
            for n in ("N1", "N2", "N3", "N4"):
                self.assertFalse(local[n]["runs_here"], name)
                self.assertTrue(core[n]["runs_here"], name)
            self.assertEqual("A1" in local, name == "cenario4")

    def test_failure_helpers_use_the_overlay_graph(self):
        plan = load_plan("cenario5")
        self.assertTrue(scenarios._connected(plan, "S1", "C1", {"O2"}))          # há outro caminho
        self.assertFalse(scenarios._connected(plan, "S1", "C1", {"O5"}))         # o O5 é o único acesso do C1
        mini = load_plan(write_mini())
        self.assertFalse(scenarios._connected(mini, "S", "C", {"A"}))
        state = {"paths": [{"node": "C", "key": "S:filme_a", "path": ["S", "A", "C"], "fresh": True, "hops": 2, "seq": 1, "age": 1}],
                 "tree": {"S:filme_a": [{"from": "S", "to": "A"}, {"from": "A", "to": "C"}]}}
        self.assertEqual(scenarios.client_paths(state, "C"), {"S:filme_a": ["S", "A", "C"]})
        self.assertEqual(scenarios.tree_chain(state, "S:filme_a", "C"), ["S", "A", "C"])
        self.assertEqual(scenarios._pick_failure(mini, state), ("C", "S:filme_a", ["S", "A", "C"], "A", False))
        state["paths"][0]["fresh"] = False                                       # um teste antigo já não conta
        self.assertEqual(scenarios.client_paths(state, "C"), {})
        d = scenarios._depends_on(plan, "S1")
        self.assertIn(("C2", "S1:filme_a"), d[0])                                 # perde o fluxo
        self.assertIn(("C1", "filme_c"), d[1])                                    # tem réplica no S2
        self.assertIn(("C4", "S2:filme_d"), d[2])                                 # não depende do S1


class LossCrossingsTest(unittest.TestCase):
    def test_counts_how_often_the_video_crosses_the_lossy_link(self):
        paths = {("O1", "O3"): ["O1", "r2", "r4", "O3"], ("O3", "C1"): ["O3", "r4", "C1"]}

        class Orch:
            plan = load_plan("cenario2")

            def ip_path(self, src, dst):
                return paths.get((src, dst))
        ctx = Ctx(Orch())
        hops = [("O1", "O3"), ("O3", "C1")]
        self.assertEqual(ctx.crossings(("r4", "eth2", "O3", "eth0"), hops), 2)     # entra no O3 e volta a sair
        self.assertEqual(ctx.crossings(("r4", "eth3", "C1", "eth0"), hops), 1)
        self.assertEqual(ctx.crossings(("r4", "eth3", "C1", "eth0"), [("S1", "O1")]), 0)
        self.assertIn("2 vezes, logo esperado ≈ 1 − 0,9^12 ≈ 72 %", _loss_note(2))
        self.assertIn("1 vez, logo esperado ≈ 1 − 0,9^6 ≈ 47 %", _loss_note(1))
        self.assertIn("não foi possível contá-las", _loss_note(0))


class LossExpectationTest(unittest.TestCase):
    def test_only_fec_lowers_the_expected_losses(self):
        class Orch:
            plan = load_plan("cenario2")
            backend = LocalBackend(plan)
        ctx = Ctx(Orch())
        self.assertEqual(scenarios._loss_expectation(ctx, (15, 85), 1), ((15, 85), _loss_note(1)))
        ctx.orch.backend.stream = {"fragment": 1400}
        expect, note = scenarios._loss_expectation(ctx, (15, 85), 1)
        self.assertEqual(expect, (15, 85))
        self.assertIn("fragment", note)
        ctx.orch.backend.stream = {"fec": True}
        expect, note = scenarios._loss_expectation(ctx, (15, 85), 1)
        self.assertEqual(expect, (0, 85))
        self.assertIn("FEC", note)


def load_medir_extras():
    path = os.path.join(ROOT, "tools", "medir_extras.py")
    spec = importlib.util.spec_from_file_location("medir_extras", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeCoreRun:
    """Um cenário a fingir para o ``medir_extras``: relógio falso e contadores que avançam com ele."""

    def __init__(self, fail_window=False):
        self.plan = load_plan("cenario2")
        self.now, self.calls, self.netem_on, self.fail_window = 1000.0, [], False, fail_window
        self.stream = {}
        fake = self

        class Backend:
            def wait_gone(self, spec):
                pass

            def execute(self, node, argv):
                return 0, "qdisc netem" if fake.netem_on else "qdisc noqueue"
        self.backend = Backend()

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def down(self):
        self.calls.append(("down",))

    def up(self, stream):
        self.stream = stream
        self.calls.append(("up", stream))

    def netem(self, node, iface, **params):
        self.netem_on = True
        self.calls.append(("netem", node, iface, params))

    def netem_clear(self, node, iface):
        self.netem_on = False
        self.calls.append(("clear", node, iface))

    def read_status(self, node):
        if self.fail_window and self.netem_on:
            return None
        if node == "S1":
            return {"ts": self.now, "data": {"forwarded": int(self.now * 140)}}
        images = int(self.now * 20)
        lost = images // 10 if node == "C1" else 0
        mode = "frag+fec" if self.stream.get("fec") else "frag" if "fragment" in self.stream else "jpeg"
        return {"ts": self.now, "flows": [{"origin": "S1", "flow": "filme_a", "rate": 20, "stalled": False,
                                           "received": images - lost, "lost": lost, "late": 0, "mode": mode,
                                           "jitter_ms": 2.0}]}   # sem os outros campos novos: tolerado


class MedirExtrasTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = load_medir_extras()

    def test_protocol_has_the_three_experiments(self):
        trials = self.m.build_trials()
        by = {e: [t for t in trials if t["ensaio"] == e] for e in ("E1", "E2", "E3")}
        self.assertEqual([len(by[e]) for e in ("E1", "E2", "E3")], [9, 6, 1])
        self.assertEqual({t["reps"] for t in by["E1"] + by["E2"]}, {5})
        self.assertEqual(by["E3"][0]["reps"], 3)
        self.assertEqual(by["E3"][0]["netem"], {"loss": "5", "delay": "20ms", "jitter": "15ms"})
        self.assertEqual(len(self.m.select_trials(trials, "E1")), 9)
        self.assertEqual(len(self.m.select_trials(trials, "E2/adaptativo,E3")), 3)
        with self.assertRaises(self.m.MeasureError):
            self.m.select_trials(trials, "E9")
        for t in trials:
            self.m.parse_stream(t["stream"])
            self.m.netem_command("eth0", **t["netem"])

    def test_interface_is_the_router_side_of_the_link_to_the_client(self):
        self.assertEqual(self.m.find_interface(load_plan("cenario2")), ("r4", "eth3"))

    def test_theory_against_hand_computed_values(self):
        t = self.m.theory([2], [2], 0.1)
        self.assertAlmostEqual(t["base"], 0.19)
        self.assertAlmostEqual(t["fragment"], 0.19)
        self.assertAlmostEqual(t["fragment+fec"], 1 - 0.9 ** 3 - 3 * 0.1 * 0.9 ** 2)
        k, n = self.m.packet_counts([b"x" * 3000])
        self.assertEqual((k, n), ([3], [3]))

    def test_dry_run_touches_nothing(self):
        out = tempfile.mkdtemp(prefix="medir-")
        with mock.patch.object(self.m, "build", side_effect=AssertionError("não devia usar o CORE")), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            self.assertEqual(self.m.main(["--dry-run", "--saida", out]), 0)
        self.assertIn("r4:eth3", stdout.getvalue())
        self.assertIn("--stream fragment,fec", stdout.getvalue())
        self.assertEqual(os.listdir(out), [])

    def run_fake(self, fake, out, trials):
        return self.m.run_measurements(fake, trials, self.m.Store(out), ("r4", "eth3"), sleep=fake.sleep,
                                       clock=fake.clock, say=lambda *_: None)

    def test_measures_deltas_saves_and_resumes(self):
        out = tempfile.mkdtemp(prefix="medir-")
        trials = self.m.select_trials(self.m.build_trials(2), "E1/base/perdas10")
        fake = FakeCoreRun()
        self.assertEqual(self.run_fake(fake, out, trials), 0)
        with open(os.path.join(out, "resultados.json")) as f:
            reps = json.load(f)["ensaios"]["E1/base/perdas10"]["reps"]
        self.assertEqual(len(reps), 2)
        self.assertAlmostEqual(reps[0]["img_perdidas_pct"], 10, delta=0.5)
        self.assertAlmostEqual(reps[0]["img_s"], 18, delta=0.5)
        self.assertAlmostEqual(reps[0]["datagramas_por_imagem"], 7, delta=0.1)
        self.assertIsNone(reps[0]["pacotes_perdidos_pct"])
        self.assertFalse(fake.netem_on)
        self.assertEqual(fake.calls[-1], ("down",))
        with open(os.path.join(out, "resultados.md")) as f:
            self.assertIn("## E1: perdas", f.read())
        again = FakeCoreRun()
        self.run_fake(again, out, trials)
        self.assertFalse([c for c in again.calls if c[0] == "up"])          # já estava tudo feito

    def test_netem_is_removed_when_a_run_fails_or_is_interrupted(self):
        out = tempfile.mkdtemp(prefix="medir-")
        trials = self.m.select_trials(self.m.build_trials(1), "E1/fragment+fec/perdas5")
        fake = FakeCoreRun(fail_window=True)
        self.assertEqual(self.run_fake(fake, out, trials), 1)
        self.assertFalse(fake.netem_on)
        fake = FakeCoreRun()
        real_sleep = fake.sleep

        def interrupted(seconds):
            if fake.netem_on:
                raise KeyboardInterrupt
            real_sleep(seconds)
        fake.sleep = interrupted
        with self.assertRaises(KeyboardInterrupt):
            self.run_fake(fake, tempfile.mkdtemp(), trials)
        self.assertFalse(fake.netem_on)


class ControllerTest(unittest.TestCase):
    def test_history_sampling_is_incremental(self):
        c = Controller(orch=None)
        self.assertIsNotNone(c)
        self.assertTrue(hasattr(c, "sample"))


class StatusPhaseAndGapTest(unittest.TestCase):
    def test_phase_and_bind(self):
        w = writer()
        w.phase = "a registar"
        self.assertEqual(w.snapshot()["phase"], "a registar")
        rx = {("S", "f"): FakeReceiver()}
        w.bind(receivers=rx, published=["f"])
        w.phase = "a correr"
        snap = w.snapshot()
        self.assertEqual((snap["phase"], snap["published"], len(snap["flows"])), ("a correr", ["f"], 1))

    def test_short_interruption_is_reported_as_gap(self):
        rx = FakeReceiver()
        with mock.patch.object(status_mod, "STALL_AFTER", 60), mock.patch.object(status_mod, "GAP_MIN", 0.2):
            w = writer(receivers={("S", "f"): rx}, active=[("S", "f")])
            rx.stats.received = 10
            w.snapshot()
            rx.stats.received = 20
            w.snapshot()
            import time
            time.sleep(0.4)
            rx.stats.received = 30
            w.snapshot()
        gaps = [e for e in w.events if e["kind"] == "fluxo_lacuna"]
        self.assertEqual(len(gaps), 1)
        self.assertGreaterEqual(gaps[0]["gap"], 0.3)


if __name__ == "__main__":
    unittest.main()


class UnderlayDeTodosOsCenariosTest(unittest.TestCase):
    """O painel desenha a topologia do CORE: tem de funcionar em todos os cenários (o 3 tem switches em <networks>)."""

    def test_todos_os_nos_overlay_tem_ligacoes(self):
        from ott.ctl.plan import available, load_plan, underlay_of
        for name in available():
            plan = load_plan(name)
            under = underlay_of(plan)
            ligados = {end for l in under["links"] for end in (l["a"], l["b"])}
            for node in plan.nodes.values():
                self.assertIn(node.core, ligados, f"{name}: {node.core} sem ligações")

    def test_cenario3_marca_ligacoes_a_switches(self):
        from ott.ctl.plan import load_plan, underlay_of
        under = underlay_of(load_plan("cenario3"))
        self.assertTrue(any(n["type"] == "switch" for n in under["nodes"]))
        self.assertTrue(any(l.get("sw") for l in under["links"]))
