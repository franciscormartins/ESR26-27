# PYTHONPATH=src python3 -m unittest tests.test_fragment -v
import itertools
import os
import struct
import unittest
from unittest import mock

from ott.streaming.fragment import (DEFAULT_FRAG_SIZE, MAX_FRAME, PT_FEC, PT_FRAG,
                                    FrameAssembler, fragment_frame, parse_fragment)
from ott.streaming.rtp import PacketError, RtpPacket, unpack_data
from ott.streaming.server import StreamSource, main

from tests.test_streaming import write_mjpeg

S = 64


def image(length, salt=0):
    return bytes((i * 7 + salt) % 251 for i in range(length))


def packets(frame, frame_no=1, fec=False, timestamp=None, size=S):
    ts = frame_no * 4500 if timestamp is None else timestamp
    return [RtpPacket(i, ts, payload, pt=pt, marker=marker)
            for i, (pt, marker, payload) in enumerate(fragment_frame(frame, frame_no, size, fec))]


def feed(assembler, rtps, arrival=0.0):
    out = []
    for rtp in rtps:
        out += assembler.add(rtp, arrival)
    return out


class FragmentTest(unittest.TestCase):
    def test_roundtrip(self):
        for length, n in ((1, 1), (S - 1, 1), (S, 1), (3 * S, 3), (3 * S + 1, 4)):
            for fec in (False, True):
                frame = image(length)
                sent = packets(frame, fec=fec)
                self.assertEqual(len(sent), n + fec)
                self.assertEqual([p.marker for p in sent], [0] * (n - 1) + [1] + [0] * fec)
                self.assertEqual([p.pt for p in sent], [PT_FRAG] * n + [PT_FEC] * fec)
                asm = FrameAssembler()
                (got,) = feed(asm, sent)
                self.assertEqual((got.frame_no, got.timestamp, got.data, got.recovered),
                                 (1, 4500, frame, False))
                self.assertEqual((asm.recovered, asm.incomplete, asm.duplicates, asm.invalid),
                                 (0, 0, 0, 0))

    def test_header_layout(self):
        (pt, marker, payload), = fragment_frame(b"jpeg", 65537)
        self.assertEqual((pt, marker, payload), (96, 1, struct.pack("!HBBI", 1, 0, 1, 4) + b"jpeg"))
        self.assertEqual(parse_fragment(payload), (1, 0, 1, 4, b"jpeg"))

    def test_recovers_any_single_loss(self):
        for length in (1, 4 * S, 3 * S + 5):
            frame = image(length)
            sent = packets(frame, fec=True)
            for lost in range(len(sent) - 1):
                asm = FrameAssembler()
                (got,) = feed(asm, sent[:lost] + sent[lost + 1:])
                self.assertEqual((got.data, got.recovered, asm.recovered), (frame, True, 1))

    def test_two_losses_are_not_recovered(self):
        sent = packets(image(4 * S), fec=True)
        for a, b in itertools.combinations(range(4), 2):
            asm = FrameAssembler()
            self.assertEqual(feed(asm, [p for i, p in enumerate(sent) if i not in (a, b)]), [])
            self.assertEqual(asm.recovered, 0)

    def test_lost_parity_does_not_matter(self):
        frame = image(3 * S)
        asm = FrameAssembler()
        (got,) = feed(asm, packets(frame, fec=True)[:-1])
        self.assertEqual((got.data, got.recovered), (frame, False))

    def test_any_order_and_duplicates(self):
        frame = image(3 * S + 9)
        for fec in (False, True):
            for order in itertools.permutations(packets(frame, fec=fec)):
                asm = FrameAssembler()
                twice = [p for p in order for _ in range(2)]
                self.assertEqual([f.data for f in feed(asm, twice)], [frame])
                self.assertEqual(asm.invalid, 0)
                self.assertEqual(asm.duplicates, len(order))

    def test_interleaved_images(self):
        a, b = image(3 * S, 1), image(2 * S + 3, 2)
        mixed = [p for pair in itertools.zip_longest(packets(a, 1), packets(b, 2))
                 for p in pair if p]
        got = feed(FrameAssembler(), mixed)
        self.assertEqual({f.frame_no: f.data for f in got}, {1: a, 2: b})

    def test_eviction_counts_incomplete(self):
        asm = FrameAssembler(max_pending=2)
        first = packets(image(2 * S), 1)
        feed(asm, first[:1] + packets(image(2 * S), 2)[:1])
        self.assertEqual(asm.incomplete, 0)
        feed(asm, packets(image(2 * S), 3)[:1])
        self.assertEqual(asm.incomplete, 1)
        # o que sobra da imagem abandonada não a reabre
        self.assertEqual(feed(asm, first), [])
        self.assertEqual(asm.incomplete, 1)

    def test_timeout_counts_incomplete(self):
        asm = FrameAssembler(timeout=1.0)
        old = packets(image(2 * S), 1)
        feed(asm, old[:1], arrival=10.0)
        feed(asm, packets(image(S), 2), arrival=11.0)
        self.assertEqual(asm.incomplete, 0)
        self.assertEqual(feed(asm, old[1:], arrival=11.5), [])
        self.assertEqual(asm.incomplete, 1)

    def test_frame_number_wraps(self):
        asm = FrameAssembler()
        numbers = (65534, 65535, 0, 1)
        got = []
        for i, number in enumerate(numbers):
            got += feed(asm, packets(image(2 * S, i), number, timestamp=i * 4500), i * 0.05)
        self.assertEqual([f.frame_no for f in got], list(numbers))
        self.assertEqual(asm.duplicates, 0)

    def test_reset_forgets_images_but_keeps_counters(self):
        asm = FrameAssembler()
        sent = packets(image(2 * S))
        feed(asm, sent[:1] + sent[:1])
        asm.reset()
        self.assertEqual(feed(asm, sent[1:]), [])
        self.assertEqual((asm.duplicates, asm.incomplete), (1, 0))

    def test_more_than_255_fragments(self):
        self.assertEqual(len(fragment_frame(image(255 * S), 1, S, fec=True)), 256)
        with self.assertRaises(PacketError):
            fragment_frame(image(255 * S + 1), 1, S)

    def test_rejects_bad_frames_and_sizes(self):
        for bad in (b"", bytes(MAX_FRAME + 1)):
            with self.assertRaises(PacketError):
                fragment_frame(bad, 1)
        with self.assertRaises(ValueError):
            fragment_frame(b"x", 1, 63)

    def test_rejects_invalid_payloads(self):
        def pl(idx, n, total, length):
            return struct.pack("!HBBI", 1, idx, n, total) + b"x" * length

        bad = [b"", b"1234567", pl(0, 1, 4, 0),          # truncados
               pl(0, 1, 4, 3), pl(0, 1, 4, 5),           # n=1: comprimento errado
               pl(0, 0, 4, 4), pl(3, 2, 128, 64),        # n=0, idx>n
               pl(0, 1, 0, 1), pl(0, 1, MAX_FRAME + 1, 1), pl(0, 5, 4, 1),
               pl(0, 3, 192, 63 - 10),                   # S não dá n fragmentos
               pl(2, 3, 192, 65),                        # último maior que S
               pl(2, 3, 190, 63),                        # S não inteiro
               pl(3, 3, 192, 10)]                        # paridade curta
        for payload in bad:
            with self.assertRaises(PacketError, msg=payload[:8]):
                parse_fragment(payload)
            asm = FrameAssembler()
            self.assertEqual(asm.add(RtpPacket(1, 0, payload, pt=PT_FRAG), 0.0), [])
            self.assertEqual(asm.invalid, 1)

    def test_rejects_wrong_payload_type_and_incoherent_fragments(self):
        sent = packets(image(3 * S), fec=True)
        asm = FrameAssembler()
        asm.add(RtpPacket(0, 4500, sent[0].payload, pt=PT_FEC), 0.0)     # dados como paridade
        asm.add(RtpPacket(0, 4500, sent[3].payload, pt=PT_FRAG), 0.0)    # paridade como dados
        asm.add(RtpPacket(0, 4500, sent[0].payload, pt=26), 0.0)
        self.assertEqual(asm.invalid, 3)
        feed(asm, sent[:1])
        other = packets(image(4 * S), timestamp=4500)                    # mesma imagem, outro n
        self.assertEqual(feed(asm, other[1:2]), [])
        self.assertEqual(asm.invalid, 4)
        self.assertEqual([f.data for f in feed(asm, sent[1:3])], [image(3 * S)])


class RebuiltCountTest(unittest.TestCase):
    def test_late_fragment_is_not_counted_as_recovered(self):
        """Só vinha atrasado (a paridade passou-lhe à frente): não houve perda nenhuma."""
        assembler = FrameAssembler()
        rtps = packets(image(3 * S), fec=True)
        self.assertEqual(len(feed(assembler, rtps[:2] + rtps[3:])), 1)
        self.assertEqual(assembler.recovered, 1)
        feed(assembler, [rtps[2]])
        self.assertEqual(assembler.recovered, 0)
        feed(assembler, [rtps[2]])
        self.assertEqual((assembler.recovered, assembler.duplicates), (0, 1))


class SourceTest(unittest.TestCase):
    def run_source(self, frames, **options):
        path = write_mjpeg(frames)
        self.addCleanup(os.unlink, path)
        sent = []
        clock = itertools.count(1000, 4500)
        with mock.patch("ott.streaming.server.rtp_timestamp", lambda: next(clock)):
            source = StreamSource("S1", "f", path, sent.append, fps=1000, loop=False, **options)
            source.start().join(5)
        self.assertFalse(source.is_alive())
        return source, sent

    def test_default_bytes_are_unchanged(self):
        frames = [b"um", image(3000)]
        source, sent = self.run_source(frames)
        expected = [b"OT\x02\x02S1\x01f\x02S1"
                    + struct.pack("!BBHII", 0x80, 26, i + 1, 1000 + i * 4500, source.ssrc) + frame
                    for i, frame in enumerate(frames)]
        self.assertEqual(sent, expected)
        self.assertEqual((source.sent, source.packets_sent), (2, 2))

    def test_fragmented_stream(self):
        frames = [image(3 * S + 1), image(S, 3)]
        source, sent = self.run_source(frames, frag_size=S, fec=True)
        rtps = [RtpPacket.decode(unpack_data(d)[2]) for d in sent]
        self.assertEqual([r.seq for r in rtps], list(range(1, 8)))
        self.assertEqual([r.timestamp for r in rtps], [1000] * 5 + [5500] * 2)
        self.assertEqual([r.marker for r in rtps], [0, 0, 0, 1, 0, 1, 0])
        self.assertEqual({r.ssrc for r in rtps}, {source.ssrc})
        self.assertEqual((source.sent, source.packets_sent), (2, 7))
        got = feed(FrameAssembler(), rtps)
        self.assertEqual([(f.frame_no, f.data) for f in got], [(1, frames[0]), (2, frames[1])])

    def test_oversized_image_is_skipped(self):
        with self.assertLogs("ott.stream.server", "WARNING"):
            source, sent = self.run_source([b"a", image(255 * S + 1), b"b"], frag_size=S)
        rtps = [RtpPacket.decode(unpack_data(d)[2]) for d in sent]
        self.assertEqual([(r.seq, parse_fragment(r.payload)[0]) for r in rtps], [(1, 1), (2, 2)])
        self.assertEqual(source.sent, 2)

    def test_fec_implies_fragmenting_and_size_is_validated(self):
        source, sent = self.run_source([b"abc"], fec=True)
        self.assertEqual((source.frag_size, len(sent)), (DEFAULT_FRAG_SIZE, 2))
        for bad in (63, 1401, -1):
            with self.assertRaises(ValueError):
                StreamSource("S1", "f", "nao-existe", sent.append, frag_size=bad)
        with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
            main(["--to", "127.0.0.1", "--fragment", "63"])

    def test_no_destinations_counts_nothing(self):
        path = write_mjpeg([image(3 * S)])
        self.addCleanup(os.unlink, path)
        source = StreamSource("S1", "f", path, lambda packet: 0, fps=1000, loop=False, frag_size=S)
        source.start().join(5)
        self.assertEqual((source.sent, source.packets_sent), (0, 0))


if __name__ == "__main__":
    unittest.main()
