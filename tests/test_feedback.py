# Relatórios do recetor (RECEIVER_REPORT, D46): regras sem rede e S - A - C com nós reais.
# PYTHONPATH=src python3 -m unittest tests.test_feedback -v
import threading
import unittest

from ott.feedback import ReceiverReporter, ReportRelay
from ott.protocol import MAX_PATH, MsgType, make_msg, validate
from ott.routing import AnnouncementPublisher, RouteEntry, RoutingTable

from tests.test_integration import make_node, wait_for

FLOW = "filme_a"
KEY = (FLOW, "C")


class FakeNode:
    def __init__(self, node_id="A"):
        self.id = node_id
        self.sent = []
        self.handlers = {}
        self.up = True

    def register_handler(self, kind, fn):
        self.handlers[kind] = fn

    def send(self, dest, msg):
        if self.up:
            self.sent.append((dest, validate(msg)))
        return self.up


class FakeStats:
    def __init__(self, expected=0, received=0, seq=0, ssrc=7):
        self.ssrc = ssrc
        self.jitter = 0.003
        self.frames = 20, 2, 1                                 # por imagem
        self.set(expected, received, seq)

    def set(self, expected, received, seq):
        self.snapshot = (expected, received, seq)

    def rr_snapshot(self):
        return self.snapshot

    def rr_frames(self):
        return self.frames


class FakeReceiver:
    def __init__(self, origin="S", flow=FLOW, stats=None):
        self.origin = origin
        self.flow = flow
        self.stats = stats or FakeStats(100, 90, 100)


def report_msg(src="C", **changes):
    data = dict(server_id="S", flow=FLOW, client="C", ssrc=7, fraction_lost=0.1,
                lost=10, highest_seq=100, jitter=0.003, hops=0)
    data.update(changes)
    return make_msg(MsgType.RECEIVER_REPORT, src, **data)


def table_with_route(node_id, upstream, destinations):
    table = RoutingTable()
    route = table.put(RouteEntry(flow=FLOW, origin="S", metric=1, upstream=upstream))
    route.destinations.update(destinations)
    table._refresh_state(route, node_id)
    return table


class ReportRelayTest(unittest.TestCase):
    def relay(self, node_id="A", upstream="S", destinations=("C",), **kwargs):
        node = FakeNode(node_id)
        table = table_with_route(node_id, upstream, destinations)
        return node, ReportRelay(node, table, **kwargs).attach()

    def deliver(self, node, neighbor, msg):
        node.handlers[MsgType.RECEIVER_REPORT](node, neighbor, msg)

    def test_forwards_upstream_adding_a_hop(self):
        node, relay = self.relay()
        msg = report_msg(frames=5, extra="x")
        self.deliver(node, "C", msg)
        (dest, out), = node.sent
        self.assertEqual((dest, out["src"], out["data"]["client"], out["data"]["hops"],
                          out["data"]["frames"]), ("S", "A", "C", 1, 5))
        self.assertNotIn("extra", out["data"])
        self.assertEqual(msg["data"]["hops"], 0)      # a original não é alterada
        self.assertEqual((relay.latest(), relay.dropped), ({}, 0))

    def test_only_accepts_from_an_active_destination(self):
        node, relay = self.relay()
        self.deliver(node, "S", report_msg())
        self.deliver(node, "X", report_msg())
        self.deliver(node, "C", report_msg(flow="outro"))
        self.assertEqual((node.sent, relay.latest(), relay.dropped), ([], {}, 3))

    def test_dropped_without_upstream(self):
        node, relay = self.relay(upstream=None)
        self.deliver(node, "C", report_msg())
        self.assertEqual((node.sent, relay.latest(), relay.dropped), ([], {}, 1))

    def test_hop_limit(self):
        node, relay = self.relay()
        self.deliver(node, "C", report_msg(hops=MAX_PATH - 1))
        self.assertEqual((node.sent, relay.dropped), ([], 1))
        self.deliver(node, "C", report_msg(hops=MAX_PATH - 2))
        self.assertEqual(node.sent[0][1]["data"]["hops"], MAX_PATH - 1)

    def test_origin_keeps_the_latest_per_flow_and_client(self):
        node, relay = self.relay("S", upstream=None, destinations=("A",))
        self.deliver(node, "A", report_msg("A", hops=1, lost=1))
        first = relay.latest()[KEY]
        self.deliver(node, "A", report_msg("A", hops=1, lost=4))
        self.deliver(node, "A", report_msg("A", hops=1, lost=4))     # repetido
        latest = relay.latest()
        self.assertEqual(list(latest), [KEY])
        self.assertEqual((latest[KEY]["lost"], latest[KEY]["hops"]), (4, 2))
        self.assertGreaterEqual(latest[KEY]["t"], first["t"])
        self.assertEqual((node.sent, relay.dropped), ([], 0))
        latest[KEY]["lost"] = 99                                     # é uma cópia
        self.assertEqual(relay.latest()[KEY]["lost"], 4)

    def test_number_of_stored_reports_is_limited(self):
        node, relay = self.relay("S", upstream=None, destinations=("A",), max_reports=2)
        for client in ("C1", "C2", "C1", "C3"):
            self.deliver(node, "A", report_msg("A", client=client))
        self.assertEqual(sorted(relay.latest()), [(FLOW, "C1"), (FLOW, "C3")])


class ReceiverReporterTest(unittest.TestCase):
    def setUp(self):
        self.node = FakeNode("C")
        self.table = table_with_route("C", "A", ())
        self.receiver = FakeReceiver()
        self.receivers = {("S", FLOW): self.receiver}
        self.reporter = ReceiverReporter(self.node, self.table, lambda: self.receivers)

    def last(self):
        return self.node.sent[-1][1]["data"]

    def test_report_fields(self):
        self.assertEqual(self.reporter.report_once(), 1)
        self.assertEqual(self.node.sent[0][0], "A")
        self.assertEqual(self.last(), {
            "server_id": "S", "flow": FLOW, "client": "C", "ssrc": 7,
            "fraction_lost": 0.1, "lost": 10, "highest_seq": 100, "jitter": 0.003,
            "hops": 0, "frames": 20, "frames_lost": 2, "recovered": 1})

    def test_fraction_lost_refers_to_the_interval(self):
        self.reporter.report_once()
        self.receiver.stats.set(200, 140, 200)      # 100 esperados, 50 recebidos
        self.reporter.report_once()
        self.assertEqual((self.last()["fraction_lost"], self.last()["lost"]), (0.5, 60))
        self.reporter.report_once()                  # nada de novo
        self.assertEqual(self.last()["fraction_lost"], 0.0)
        self.receiver.stats.set(210, 160, 210)      # atrasados: recebidos > esperados
        self.reporter.report_once()
        self.assertEqual(self.last()["fraction_lost"], 0.0)

    def test_failed_send_keeps_the_interval(self):
        self.reporter.report_once()
        self.node.up = False
        self.receiver.stats.set(150, 90, 150)
        self.assertEqual(self.reporter.report_once(), 0)
        self.node.up = True
        self.receiver.stats.set(200, 140, 200)
        self.reporter.report_once()
        self.assertEqual(self.last()["fraction_lost"], 0.5)

    def test_new_ssrc_restarts_the_interval(self):
        self.reporter.report_once()
        self.receiver.stats.ssrc = 8
        self.receiver.stats.set(10, 8, 10)
        self.reporter.report_once()
        self.assertEqual((self.last()["ssrc"], self.last()["fraction_lost"]), (8, 0.2))

    def test_skips_receivers_without_packets_or_upstream(self):
        self.receivers = {
            ("S", FLOW): FakeReceiver(stats=FakeStats(ssrc=None)),
            (None, "b"): FakeReceiver(origin=None, flow="b"),
            ("S", "c"): FakeReceiver(flow="c"),                 # sem rota
        }
        self.assertEqual((self.reporter.report_once(), self.node.sent), (0, []))

    def test_one_broken_receiver_does_not_stop_the_others(self):
        broken = FakeReceiver(flow="b")
        broken.stats = object()
        self.receivers = {("S", "b"): broken, ("S", FLOW): self.receiver}
        with self.assertLogs("ott.feedback", "ERROR"):
            self.assertEqual(self.reporter.report_once(), 1)

    def test_periodic_start_and_stop(self):
        reporter = ReceiverReporter(self.node, self.table, self.receivers,
                                    interval=0.02, client_id="cliente")
        reporter.start().start()
        try:
            self.assertTrue(wait_for(lambda: len(self.node.sent) >= 2, 3))
            self.assertEqual(self.last()["client"], "cliente")
        finally:
            reporter.stop()
        self.assertFalse(reporter._thread.is_alive())
        count = len(self.node.sent)
        threading.Event().wait(0.1)
        self.assertEqual(len(self.node.sent), count)
        reporter.stop()                                  # repetido: sem efeito

    def test_invalid_interval(self):
        with self.assertRaises(ValueError):
            ReceiverReporter(self.node, self.table, {}, interval=0)


class FeedbackIntegrationTest(unittest.TestCase):
    """S - A - C: o relatório de C chega a S pelo mesmo ramo do vídeo."""

    def setUp(self):
        self.nodes, self.tables, self.relays = {}, {}, {}
        self.publisher = None
        self.addCleanup(self.stop)
        for nid in ("S", "A", "C"):
            node = self.nodes[nid] = make_node(nid, 0)
            self.tables[nid] = RoutingTable().attach(node)
            self.relays[nid] = ReportRelay(node, self.tables[nid]).attach()
            node.start()
        ports = {nid: self.nodes[nid]._server.getsockname()[1] for nid in ("S", "C")}
        self.nodes["A"].add_targets({("127.0.0.1", port): nid for nid, port in ports.items()})
        self.assertTrue(wait_for(lambda: self.nodes["A"].neighbor_ids() == ["C", "S"]))
        self.publisher = AnnouncementPublisher(
            self.nodes["S"], [FLOW], interval=0.2, routing_table=self.tables["S"]).start()
        self.assertTrue(wait_for(lambda: self.tables["C"].upstream_of("S", FLOW) == "A"))

    def stop(self):
        if self.publisher is not None:
            self.publisher.stop()
        for node in self.nodes.values():
            node.stop()
        for table in self.tables.values():
            table.close()

    def test_report_reaches_the_origin(self):
        self.assertTrue(self.tables["C"].activate(self.nodes["C"], "S", FLOW))
        self.assertTrue(wait_for(
            lambda: self.tables["S"].active_destinations("S", FLOW) == ("A",)
            and self.tables["A"].active_destinations("S", FLOW) == ("C",)))
        reporter = ReceiverReporter(self.nodes["C"], self.tables["C"],
                                    {("S", FLOW): FakeReceiver()})
        self.assertEqual(reporter.report_once(), 1)
        self.assertTrue(wait_for(lambda: KEY in self.relays["S"].latest()))
        report = self.relays["S"].latest()[KEY]
        self.assertEqual((report["hops"], report["lost"], report["server_id"]), (2, 10, "S"))
        self.assertEqual([self.relays[n].latest() for n in ("A", "C")], [{}, {}])
        self.assertEqual([r.dropped for r in self.relays.values()], [0, 0, 0])


if __name__ == "__main__":
    unittest.main()
