import json
import socket
import struct
import unittest

from ott import protocol as proto
from ott.protocol import MsgType, ProtocolError, make_msg


def raw_send(sock, obj):
    raw = json.dumps(obj).encode()
    sock.sendall(struct.pack("!I", len(raw)) + raw)


class ProtocolTest(unittest.TestCase):
    def test_roundtrip_and_eof(self):
        a, b = socket.socketpair()
        msg = proto.make_msg(proto.MsgType.HELLO, "O1", x=[1, 2])
        proto.send_msg(a, msg)
        self.assertEqual(proto.recv_msg(b), msg)
        a.close()
        self.assertIsNone(proto.recv_msg(b))
        b.close()

    def test_valid_messages(self):
        good = [
            make_msg(MsgType.HELLO, "A"),
            make_msg(MsgType.PING, "A", ts=1.5),
            make_msg(MsgType.PONG, "A", ts=3),
            make_msg(MsgType.REGISTER, "A"),
            make_msg(MsgType.NEIGHBORS, "A", neighbors=[{"id": "B", "host": "h", "port": 5}]),
            make_msg(MsgType.NEIGHBORS, "A", neighbors=[]),
            make_msg(MsgType.ERROR, "A", reason="x"),
            make_msg(MsgType.REPLACE, "A", have=["B"], lost=[], need=1),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1, metric=0),
            make_msg(MsgType.ACTIVATE, "C1", server_id="S1", flow="filme_a", subscriber_id="C1"),
            make_msg(MsgType.DEACTIVATE, "C1", server_id="S1", flow="filme_a", subscriber_id="C1"),
            # subscrições agregadas: subscriber_id é opcional (informativo)
            make_msg(MsgType.ACTIVATE, "O2", server_id="S1", flow="filme_a"),
            make_msg(MsgType.DEACTIVATE, "O2", server_id="S1", flow="filme_a"),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1,
                     metric=1, delay=0.0015),
            make_msg(MsgType.WITHDRAW, "O2", server_id="S1", flow="filme_a", epoch=3),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1,
                     path=["S1"]),
            make_msg(MsgType.ROUTE_TEST, "O2", server_id="S1", flow="filme_a", seq=7,
                     path=["S1", "O1", "O2"]),
        ]
        for m in good:
            self.assertIs(proto.validate(m), m)

    def test_invalid_messages(self):
        bad = [
            "texto",
            [],
            {"src": "A", "data": {}},                                   # sem type
            {"type": "NAO_EXISTE", "src": "A", "data": {}},             # tipo desconhecido
            {"type": "HELLO", "data": {}},                              # sem src
            {"type": "HELLO", "src": "", "data": {}},                   # src vazio
            {"type": "HELLO", "src": "A"},                              # sem data
            {"type": "HELLO", "src": "A", "data": []},                  # data não é objeto
            make_msg(MsgType.PING, "A"),                                # falta ts
            make_msg(MsgType.PING, "A", ts="agora"),                    # ts não numérico
            make_msg(MsgType.PING, "A", ts=True),                       # bool não é número
            make_msg(MsgType.NEIGHBORS, "A", neighbors="B"),
            make_msg(MsgType.NEIGHBORS, "A", neighbors=[{"id": "B"}]),  # sem host/port
            make_msg(MsgType.NEIGHBORS, "A", neighbors=[{"id": "B", "host": "h", "port": "5"}]),
            make_msg(MsgType.ERROR, "A"),
            make_msg(MsgType.REPLACE, "A", have=["B"], lost=[]),        # falta need
            make_msg(MsgType.REPLACE, "A", have=["B"], lost=[], need=0),
            make_msg(MsgType.REPLACE, "A", have="B", lost=[], need=1),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=0, metric=0),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1, metric=-1),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1, metric=float("nan")),
            make_msg(MsgType.ACTIVATE, "C1", flow="filme_a"),               # falta server_id
            make_msg(MsgType.ACTIVATE, "C1", server_id="S1", flow="filme_a", subscriber_id=7),
            make_msg(MsgType.DEACTIVATE, "C1", server_id="S1", flow="filme_a", subscriber_id=""),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1,
                     metric=1, delay=-1),
            make_msg(MsgType.ANNOUNCE, "A", server_id="S1", flow="filme_a", epoch=1,
                     metric=1, delay=float("inf")),
            make_msg(MsgType.WITHDRAW, "O2", server_id="S1", flow="filme_a"),   # falta epoch
            make_msg(MsgType.WITHDRAW, "O2", server_id="S1", flow="filme_a", epoch=0),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1),   # sem path
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", path=["S1"]),  # sem seq
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=0, path=["S1"]),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1, path=[]),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1, path="S1"),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1, path=["S1", ""]),
            make_msg(MsgType.ROUTE_TEST, "S1", server_id="S1", flow="filme_a", seq=1,
                     path=["N%d" % i for i in range(proto.MAX_PATH + 1)]),
        ]
        for m in bad:
            with self.assertRaises(ProtocolError, msg=repr(m)):
                proto.validate(m)

    def test_route_test_roundtrip_and_truncated(self):
        msg = make_msg(MsgType.ROUTE_TEST, "O1", server_id="S1", flow="filme_a", seq=3,
                       path=["S1", "O1"])
        a, b = socket.socketpair()
        proto.send_msg(a, msg)
        self.assertEqual(proto.recv_msg(b), msg)
        raw = json.dumps(msg).encode()
        a.sendall(struct.pack("!I", len(raw)) + raw[:len(raw) // 2])   # truncada
        a.close()
        self.assertIsNone(proto.recv_msg(b))
        b.close()

    def test_send_refuses_invalid(self):
        a, b = socket.socketpair()
        with self.assertRaises(ProtocolError):
            proto.send_msg(a, make_msg(MsgType.PING, "A"))
        a.close()
        b.close()

    def test_receiver_report_validation(self):
        base = {"server_id": "S1", "flow": "filme_a", "client": "C1", "ssrc": 7,
                "fraction_lost": 0.25, "lost": 3, "highest_seq": 70000,
                "jitter": 0.002, "hops": 0}

        def report(**changes):
            return make_msg(MsgType.RECEIVER_REPORT, "C1", **dict(base, **changes))

        for msg in (report(), report(fraction_lost=0, jitter=0),
                    report(fraction_lost=1, frames=10, frames_lost=0, recovered=2)):
            self.assertIs(proto.validate(msg), msg)
        bad = {"server_id": "", "flow": 1, "client": "", "ssrc": -1,
               "fraction_lost": 1.5, "lost": 1.0, "highest_seq": True,
               "jitter": float("nan"), "hops": -1, "frames": -1,
               "frames_lost": "0", "recovered": 0.5}
        for field, value in bad.items():
            with self.subTest(field=field), self.assertRaises(ProtocolError):
                proto.validate(report(**{field: value}))
        with self.assertRaises(ProtocolError):
            proto.validate(report(fraction_lost=-0.1))
        for field in base:
            msg = report()
            del msg["data"][field]
            with self.subTest(missing=field), self.assertRaises(ProtocolError):
                proto.validate(msg)

    def test_receiver_report_roundtrip_and_truncated(self):
        msg = make_msg(MsgType.RECEIVER_REPORT, "C1", server_id="S1", flow="filme_a",
                       client="C1", ssrc=7, fraction_lost=0.0, lost=0, highest_seq=1,
                       jitter=0.0, hops=0)
        a, b = socket.socketpair()
        proto.send_msg(a, msg)
        self.assertEqual(proto.recv_msg(b), msg)
        raw = json.dumps(msg).encode()
        a.sendall(struct.pack("!I", len(raw)) + raw[:-5])
        a.close()
        self.assertIsNone(proto.recv_msg(b))
        b.close()

    def test_recv_rejects_invalid_content(self):
        for payload in ({"type": "PING", "src": "A", "data": {}}, [1, 2], "x"):
            a, b = socket.socketpair()
            raw_send(a, payload)
            with self.assertRaises(ProtocolError):
                proto.recv_msg(b)
            a.close()
            b.close()

    def test_recv_rejects_bad_json_and_oversize(self):
        a, b = socket.socketpair()
        a.sendall(struct.pack("!I", 3) + b"{{{")
        with self.assertRaises(ProtocolError):
            proto.recv_msg(b)
        a.sendall(struct.pack("!I", proto.MAX_MSG_SIZE + 1))
        with self.assertRaises(ProtocolError):
            proto.recv_msg(b)
        a.close()
        b.close()

    def test_truncated_message_is_eof(self):
        a, b = socket.socketpair()
        a.sendall(struct.pack("!I", 50) + b"{")
        a.close()
        self.assertIsNone(proto.recv_msg(b))
        b.close()

    def test_receiver_report_rejects_oversized_values(self):
        data = dict(server_id="S1", flow="f", client="C1", ssrc=1, fraction_lost=0.0,
                    lost=0, highest_seq=1, jitter=0.0, hops=0)
        proto.validate(make_msg(MsgType.RECEIVER_REPORT, "C1", **data))
        for field, value in (("client", "x" * 256), ("client", "\ud800"), ("flow", "a\nb"),
                             ("jitter", 10 ** 400), ("jitter", 1e308), ("lost", 1 << 63)):
            with self.subTest(field=field), self.assertRaises(ProtocolError):
                proto.validate(make_msg(MsgType.RECEIVER_REPORT, "C1", **{**data, field: value}))


if __name__ == "__main__":
    unittest.main()
