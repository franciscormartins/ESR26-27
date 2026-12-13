# PYTHONPATH=src python3 -m unittest tests.test_streaming -v
import os
import random
import tempfile
import threading
import time
import unittest

from ott.streaming.client import StreamReceiver, StreamStats
from ott.streaming.fragment import fragment_frame
from ott.streaming.rtp import (PacketError, RtpPacket, pack_data, seq_newer,
                               unpack_data, unpack_data_hop)
from ott.streaming.server import MjpegFile, StreamSource, udp_sender

MOVIE = os.path.join(os.path.dirname(__file__), "..", "progex", "movie.Mjpeg")


def write_mjpeg(frames):
    f = tempfile.NamedTemporaryFile(delete=False, suffix=".Mjpeg")
    for frame in frames:
        f.write(b"%05d" % len(frame) + frame)
    f.close()
    return f.name


class PacketTest(unittest.TestCase):
    def test_roundtrip(self):
        rtp = RtpPacket(65535, 123456, b"jpeg").encode()
        origin, flow, raw = unpack_data(pack_data("S1", "filme_a", rtp))
        self.assertEqual((origin, flow), ("S1", "filme_a"))
        back = RtpPacket.decode(raw)
        self.assertEqual((back.seq, back.timestamp, back.payload, back.pt),
                         (65535, 123456, b"jpeg", 26))

    def test_hop_roundtrip_and_default(self):
        rtp = RtpPacket(7, 0, b"jpeg").encode()
        self.assertEqual(unpack_data_hop(pack_data("S1", "filme_a", rtp, hop="O7")),
                         ("S1", "filme_a", "O7", rtp))
        # sem salto explícito, quem envia é a própria origem
        self.assertEqual(unpack_data_hop(pack_data("S1", "filme_a", rtp))[2], "S1")

    def test_rejects_old_version_and_truncated_hop(self):
        rtp = RtpPacket(7, 0, b"jpeg").encode()
        old = b"OT\x01\x02S1\x07filme_a" + rtp            # versão 1, sem salto
        truncated = b"OT\x02\x02S1\x07filme_a\x05O7"     # salto mais curto do que diz
        for bad in (old, truncated, b"OT\x02\x02S1\x07filme_a"):
            with self.assertRaises(PacketError):
                unpack_data_hop(bad)
        with self.assertRaises(PacketError):
            pack_data("S1", "filme_a", rtp, hop="")

    def test_rejects_garbage(self):
        for bad in (b"", b"XX\x01\x02S1", b"OT\x09\x02S1\x01f", b"OT\x01\x05S1"):
            with self.assertRaises(PacketError):
                unpack_data(bad)
        with self.assertRaises(PacketError):
            RtpPacket.decode(b"\x00" * 12)            # versão RTP 0

    def test_seq_wraparound(self):
        self.assertTrue(seq_newer(1, 65535))
        self.assertTrue(seq_newer(10, 9))
        self.assertFalse(seq_newer(9, 10))
        self.assertFalse(seq_newer(5, 5))


class StatsTest(unittest.TestCase):
    def test_loss_and_late(self):
        s = StreamStats()
        for seq in (1, 2, 5, 4, 6):                    # 3 nunca chega, 4 chega tarde
            s.update(RtpPacket(seq, seq * 4500, b""), seq * 0.05)
        self.assertEqual((s.received, s.lost, s.late), (4, 2, 1))
        self.assertAlmostEqual(s.jitter, 0.0, places=6)  # ritmo certinho: sem jitter

    def test_new_ssrc_restarts_sequence(self):
        s = StreamStats()
        for seq in range(1, 101):                      # 1.ª emissão até ao 100
            s.update(RtpPacket(seq, seq * 4500, b"", ssrc=111), seq * 0.05)
        shown = [s.update(RtpPacket(seq, seq * 4500, b"", ssrc=222), 10 + seq * 0.05)
                 for seq in range(1, 6)]               # servidor reiniciou
        self.assertEqual(shown, [True] * 5)            # não são "atrasados"
        self.assertEqual((s.received, s.lost, s.late, s.restarts), (105, 0, 0, 1))


class MjpegTest(unittest.TestCase):
    def test_reads_and_loops(self):
        path = write_mjpeg([b"a" * 3, b"bb"])
        try:
            v = MjpegFile(path, loop=True)
            self.assertEqual([v.next_frame() for _ in range(5)],
                             [b"aaa", b"bb", b"aaa", b"bb", b"aaa"])
            v.close()
            v = MjpegFile(path, loop=False)
            self.assertEqual([v.next_frame() for _ in range(3)], [b"aaa", b"bb", None])
            v.close()
        finally:
            os.unlink(path)

    @unittest.skipUnless(os.path.exists(MOVIE), "movie.Mjpeg não encontrado")
    def test_movie_has_500_frames(self):
        v = MjpegFile(MOVIE, loop=False)
        n = 0
        while v.next_frame() is not None:
            n += 1
        v.close()
        self.assertEqual(n, 500)


class LoopbackTest(unittest.TestCase):
    def test_server_to_client_over_udp(self):
        path = write_mjpeg([b"frame%d" % i for i in range(10)])
        frames = []
        rx = StreamReceiver("S1", "filme_a", port=0, bind="127.0.0.1",
                            on_frame=lambda f, rtp: frames.append(f)).start()
        send = udp_sender([("127.0.0.1", rx.port)])
        other = StreamSource("S1", "filme_b", path, send, fps=200, loop=False).start()
        src = StreamSource("S1", "filme_a", path, send, fps=200, loop=False).start()
        try:
            src.join(5)
            other.join(5)
            deadline = time.time() + 2
            while len(frames) < 10 and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(frames, [b"frame%d" % i for i in range(10)])  # só filme_a
            self.assertEqual(rx.stats.lost, 0)
            # o mesmo fluxo emitido outra vez (servidor reiniciado) também é mostrado
            again = StreamSource("S1", "filme_a", path, send, fps=200, loop=False).start()
            again.join(5)
            deadline = time.time() + 2
            while len(frames) < 20 and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(frames), 20)
            self.assertEqual((rx.stats.late, rx.stats.restarts), (0, 1))
        finally:
            rx.stop()
            send.sock.close()
            os.unlink(path)


class FrameSaverTest(unittest.TestCase):
    def test_writes_atomically_and_limits_the_rate(self):
        import os
        import tempfile
        from ott.streaming.client import FrameSaver
        path = os.path.join(tempfile.mkdtemp(), "sub", "S1_filme_a.jpg")
        saver = FrameSaver(path, fps=1)
        saver(b"um")
        saver(b"dois")            # dentro do mesmo segundo: ignorada
        with open(path, "rb") as f:
            self.assertEqual(f.read(), b"um")
        self.assertFalse(os.path.exists(path + ".tmp"))


def datagrams(images, fec=False, size=64, ssrc=1, seq=1, first=1):
    """Pacotes de um emissor fragmentado: [[datagramas da imagem]], 50 ms entre imagens."""
    out = []
    for i, image in enumerate(images):
        packets = []
        for pt, marker, payload in fragment_frame(image, first + i, size, fec):
            rtp = RtpPacket(seq, (first + i) * 4500, payload, pt=pt, ssrc=ssrc, marker=marker)
            packets.append(pack_data("S1", "f", rtp.encode()))
            seq += 1
        out.append(packets)
    return out


def whole(seq, ssrc=1):
    """Datagrama PT 26 da imagem ``seq`` (uma por pacote, 50 ms entre imagens)."""
    rtp = RtpPacket(seq, seq * 4500, b"img%d" % seq, ssrc=ssrc)
    return pack_data("S1", "f", rtp.encode())


IMAGES = [bytes([i]) * 200 for i in range(1, 6)]     # 4 fragmentos de 64 bytes


class ReceiverTest(unittest.TestCase):
    def receiver(self, **kwargs):
        self.frames = []
        return StreamReceiver("S1", "f", listen=False,
                              on_frame=lambda f, rtp: self.frames.append(f), **kwargs)

    def feed(self, rx, packets, start=0.0, gap=0.001):
        for i, packet in enumerate(packets):
            rx.handle(packet, start + i * gap)

    def test_whole_images_give_the_same_numbers_as_before(self):
        rx, old = self.receiver(), StreamStats()
        shown = []
        rng = random.Random(1)
        sent = [(s, 1) for s in (1, 2, 5, 4, 6, 6, 9, 8, 10)] + [(s, 2) for s in (1, 2, 4)]
        for n, (seq, ssrc) in enumerate(sent):
            arrival = n * 0.05 + rng.uniform(0, 0.02)
            rtp = RtpPacket(seq, seq * 4500, b"img%d" % seq, ssrc=ssrc)
            if old.update(rtp, arrival):
                shown.append(rtp.payload)
            rx.handle(whole(seq, ssrc), arrival)
        st = rx.stats
        self.assertEqual(self.frames, shown)
        for name in ("received", "lost", "late", "restarts", "ssrc", "last_seq"):
            self.assertEqual(getattr(st, name), getattr(old, name), name)
        self.assertAlmostEqual(st.jitter, old.jitter, places=9)
        self.assertEqual(st.loss_ratio(), old.loss_ratio())
        self.assertEqual(str(st), str(old))
        self.assertEqual((st.mode, st.packets, st.playout_delay), ("jpeg", len(sent), 0.0))

    def test_timestamp_wraparound_does_not_spike_the_jitter(self):
        rx = self.receiver()
        for i in range(10):
            rtp = RtpPacket(i + 1, (0xFFFFFFFF - 5 * 4500 + i * 4500) & 0xFFFFFFFF, b"x")
            rx.handle(pack_data("S1", "f", rtp.encode()), i * 0.05)
        self.assertLess(rx.stats.jitter, 0.001)
        self.assertLess(rx.stats.display_jitter, 0.001)

    def test_packet_loss_ignores_reordering(self):
        rx = self.receiver()
        self.feed(rx, [whole(s) for s in (2, 1, 3, 6, 5)])      # falta o 4
        st = rx.stats
        self.assertEqual((st.packets, st.packets_lost), (5, 1))
        self.assertAlmostEqual(st.packet_loss_ratio(), 1 / 6)
        self.assertEqual(st.rr_snapshot(), (6, 5, 6))
        self.feed(rx, [whole(s, ssrc=2) for s in (1, 3)])        # emissão nova
        self.assertEqual(st.rr_snapshot(), (3, 2, 3))            # só dela
        self.assertEqual((st.packets, st.packets_lost, st.restarts), (7, 2, 1))  # acumulam

    def test_report_frame_counts_are_of_the_current_emission(self):
        rx = self.receiver()
        images = datagrams(IMAGES, fec=True)
        del images[1][1], images[3]                       # uma refeita, uma perdida
        self.feed(rx, [p for packets in images for p in packets])
        st = rx.stats
        self.assertEqual(st.rr_frames(), (4, 1, 1))
        self.feed(rx, datagrams(IMAGES[:2], ssrc=2)[0], start=5.0)
        self.assertEqual(st.rr_frames(), (1, 0, 0))       # só a emissão nova
        self.assertEqual((st.received, st.lost, st.recovered), (5, 1, 1))     # acumulam

    def test_fragments_out_of_order_inside_an_image(self):
        rx = self.receiver()
        rng = random.Random(7)
        for i, packets in enumerate(datagrams(IMAGES)):
            rng.shuffle(packets)
            self.feed(rx, packets, start=i * 0.05)
        st = rx.stats
        self.assertEqual(self.frames, IMAGES)
        self.assertEqual((st.received, st.lost, st.late, st.packets_lost, st.mode),
                         (5, 0, 0, 0, "frag"))

    def test_images_that_overtake_each_other(self):
        one, two, three = datagrams(IMAGES[:3])
        mixed = one + [two[0]] + three + two[1:]                 # a 3 completa-se antes da 2
        rx = self.receiver()
        self.feed(rx, mixed)
        self.assertEqual(self.frames, [IMAGES[0], IMAGES[2]])
        st = rx.stats
        self.assertEqual((st.received, st.lost, st.late, st.packets_lost), (2, 1, 1, 0))
        rx = self.receiver(playout=0.1)                          # o playout volta a ordená-las
        self.feed(rx, mixed)
        rx.play(10.0)
        self.assertEqual(self.frames, IMAGES[:3])
        self.assertEqual((rx.stats.received, rx.stats.lost, rx.stats.late), (3, 0, 0))

    def test_one_lost_fragment_without_and_with_fec(self):
        for fec, delivered, lost, recovered, mode in ((False, 4, 1, 0, "frag"),
                                                      (True, 5, 0, 1, "frag+fec")):
            with self.subTest(fec=fec):
                rx = self.receiver()
                images = datagrams(IMAGES, fec=fec)
                del images[2][1]
                for i, packets in enumerate(images):
                    self.feed(rx, packets, start=i * 0.05)
                st = rx.stats
                self.assertEqual(self.frames, IMAGES if fec else IMAGES[:2] + IMAGES[3:])
                self.assertEqual((st.received, st.lost, st.late, st.recovered, st.packets_lost,
                                  st.mode), (delivered, lost, 0, recovered, 1, mode))
                self.assertIn(f"modo={mode}", str(st))
                # a imagem que nunca se completou é abandonada ao fim de 1 s
                self.feed(rx, datagrams(IMAGES[:1], fec=fec, first=6, seq=100)[0], start=5.0)
                self.assertEqual(st.incomplete, 0 if fec else 1)

    def test_a_whole_lost_image_counts_once(self):
        rx = self.receiver()
        images = datagrams(IMAGES)
        del images[2]
        self.feed(rx, [p for packets in images for p in packets])
        self.assertEqual((rx.stats.received, rx.stats.lost, rx.stats.packets_lost), (4, 1, 4))

    def test_new_ssrc_in_the_middle_of_an_image(self):
        for playout in (None, 0.1):
            with self.subTest(playout=playout):
                rx = self.receiver(playout=playout)
                old = datagrams(IMAGES[:2], fec=True, first=7, seq=500)
                self.feed(rx, old[0] + old[1][:2])
                rx.play(10.0)
                # o servidor reinicia: numeração de imagens e de pacotes recomeça
                new = datagrams(IMAGES[2:4], ssrc=2)
                self.feed(rx, [p for packets in new for p in packets], start=20.0)
                rx.play(30.0)
                st = rx.stats
                self.assertEqual(self.frames, [IMAGES[0]] + IMAGES[2:4])
                self.assertEqual((st.received, st.lost, st.late, st.restarts, st.recovered,
                                  st.mode), (3, 0, 0, 1, 0, "frag"))


class PlayoutReceiverTest(unittest.TestCase):
    def run_jitter(self, playout, count=200, spread=0.03):
        """Imagens de 50 em 50 ms com atraso de rede uniforme em [0, spread]; relógio simulado."""
        frames = []
        rx = StreamReceiver("S1", "f", listen=False, playout=playout,
                            on_frame=lambda f, rtp: frames.append(rtp.seq))
        rng = random.Random(3)
        arrivals = sorted((i * 0.05 + rng.uniform(0, spread), i) for i in range(1, count + 1))
        now = 0.0
        for arrival, seq in arrivals:
            while now + 0.001 < arrival:
                now += 0.001
                rx.play(now)
            rx.handle(whole(seq), arrival)
        while now < arrivals[-1][0] + 2.5:
            now += 0.001
            rx.play(now)
        return rx.stats, frames

    def test_fixed_delay_smooths_the_jitter(self):
        st, frames = self.run_jitter(0.06)
        self.assertEqual(frames, list(range(1, 201)))
        self.assertEqual((st.received, st.lost, st.late), (200, 0, 0))
        self.assertAlmostEqual(st.playout_delay, 0.06)
        self.assertGreater(st.jitter, 0.005)
        self.assertLess(st.display_jitter, 0.002)

    def test_adaptive_delay_smooths_the_jitter(self):
        st, frames = self.run_jitter("adaptive")
        self.assertEqual(frames, sorted(frames))
        self.assertEqual(st.received, len(frames))
        self.assertEqual(st.received + st.lost, 200)
        self.assertGreater(st.received, 180)
        self.assertGreater(st.playout_delay, 0.0)
        self.assertLess(st.display_jitter, st.jitter / 2)
        self.assertIn("playout=", str(st))

    def test_a_repeated_image_is_not_late_but_an_old_one_is(self):
        rx = StreamReceiver("S1", "f", listen=False, playout=0.1)
        rx.handle(whole(1), 0.05)
        rx.handle(whole(1), 0.051)           # repetida, ainda à espera
        self.assertEqual(rx.stats.late, 0)
        rx.handle(whole(3), 0.15)
        rx.play(1.0)
        rx.handle(whole(2), 1.0)             # já saiu a 3
        self.assertEqual((rx.stats.received, rx.stats.lost, rx.stats.late), (2, 1, 1))

    def test_thread_delivers_and_stop_ends_it(self):
        got = threading.Event()
        rx = StreamReceiver("S1", "f", listen=False, playout=0.02,
                            on_frame=lambda f, rtp: got.set()).start()
        try:
            rx.handle(whole(1), time.monotonic())
            self.assertTrue(got.wait(2))
            self.assertEqual(rx.stats.received, 1)
        finally:
            started = time.monotonic()
            rx.stop()
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertFalse(rx._player.is_alive())

    def test_without_playout_start_creates_no_thread(self):
        rx = StreamReceiver("S1", "f", listen=False).start()
        self.assertIsNone(rx._player)
        self.assertIsNone(rx.play(0.0))
        rx.stop()


if __name__ == "__main__":
    unittest.main()
