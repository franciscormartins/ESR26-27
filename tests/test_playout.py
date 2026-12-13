# PYTHONPATH=src python3 -m unittest tests.test_playout -v
import unittest

from ott.streaming.playout import PlayoutBuffer

# origens muito diferentes, como na rede: o timestamp é arbitrário (32 bits) e o
# relógio de chegada é o monotónico do recetor
TS0 = 3_000_000_000
R0 = 50.0


def ts(t):
    """Timestamp RTP de 32 bits, ``t`` segundos depois do primeiro."""
    return (TS0 + round(t * 90000)) & 0xFFFFFFFF


def receive(buf, n, t, delay=0.0):
    """Imagem gerada em ``t`` que fica completa com ``delay`` s a mais."""
    return buf.push(n, ts(t), b"img%d" % n, R0 + t + delay)


def exact(**kwargs):
    """Sem a margem mínima: os instantes saem só de ``d + K v``."""
    return PlayoutBuffer(min_delay=0.0, **kwargs)


def numbers(items):
    return [n for n, _, _ in items]


class EstimateTest(unittest.TestCase):
    def test_ewma_by_hand(self):
        buf = PlayoutBuffer()
        buf.observe(0, 100.0)                       # primeira amostra: d = r - t
        self.assertEqual((buf.d, buf.v), (100.0, 0.0))
        buf.observe(9000, 100.15)                   # r - t = 100,05
        self.assertAlmostEqual(buf.d, 100.005)      # 0,9*100 + 0,1*100,05
        self.assertAlmostEqual(buf.v, 0.0045)       # 0,1*|100,05 - 100,005|
        buf.observe(18000, 100.19)                  # r - t = 99,99
        self.assertAlmostEqual(buf.d, 100.0035)     # 0,9*100,005 + 0,1*99,99
        self.assertAlmostEqual(buf.v, 0.0054)       # 0,9*0,0045 + 0,1*0,0135

    def test_push_without_observe_seeds_the_estimate(self):
        buf = PlayoutBuffer()
        self.assertTrue(buf.push(1, ts(0), b"a", R0))
        self.assertAlmostEqual(buf.next_deadline(), R0 + 0.010)    # margem mínima
        self.assertEqual(buf.pop_due(R0), [])
        self.assertEqual(buf.pop_due(R0 + 0.010), [(1, ts(0), b"a")])

    def test_one_observation_per_image(self):
        buf = PlayoutBuffer()
        receive(buf, 1, 0.0)
        receive(buf, 2, 0.05, delay=0.008)
        self.assertAlmostEqual(buf.d - (R0 - TS0 / 90000), 0.0008)  # 0,1*0,008
        estimate = buf.d, buf.v
        receive(buf, 2, 0.05, delay=0.3)            # repetida: não é amostra
        self.assertEqual((buf.d, buf.v), estimate)


class MinDelayTest(unittest.TestCase):
    def test_calm_network_keeps_a_margin(self):
        buf = PlayoutBuffer()
        receive(buf, 1, 0.0)
        self.assertEqual((buf.v, buf.delay), (0.0, 0.010))
        # 5 ms de escalonamento não tornam a imagem tardia; sem margem tornavam
        self.assertTrue(receive(buf, 2, 0.05, delay=0.005))
        bare = exact()
        receive(bare, 1, 0.0)
        self.assertFalse(receive(bare, 2, 0.05, delay=0.005))

    def test_not_applied_to_the_fixed_mode(self):
        buf = PlayoutBuffer(fixed=0.002, min_delay=0.5)
        receive(buf, 1, 0.0)
        self.assertEqual(buf.delay, 0.002)

    def test_max_delay_wins(self):
        buf = PlayoutBuffer(min_delay=0.5, max_delay=0.2)
        receive(buf, 1, 0.0)
        self.assertEqual(buf.delay, 0.2)


class AdaptiveTest(unittest.TestCase):
    def jittery(self):
        """Buffer com um surto em curso e v > 0."""
        buf = PlayoutBuffer()
        self.assertTrue(receive(buf, 1, 0.0))
        buf.observe(ts(0.05), R0 + 0.15)            # amostra 0,1 s acima da 1.ª
        return buf

    def test_offset_is_fixed_within_a_spurt(self):
        buf = self.jittery()
        offset = buf.offset
        for i in range(2, 6):
            self.assertTrue(receive(buf, i, i * 0.05))
        self.assertEqual(buf.offset, offset)
        self.assertEqual(buf.delay, 0.010)          # v era 0 no início do surto: só a margem

    def test_pause_starts_a_spurt_with_d_plus_kv(self):
        buf = self.jittery()
        buf.pop_due(R0 + 1)
        self.assertTrue(receive(buf, 2, 2.0))       # pausa >= spurt_gap
        self.assertAlmostEqual(buf.offset, buf.d + 4.0 * buf.v)
        self.assertAlmostEqual(buf.delay, 4.0 * buf.v)
        self.assertGreater(buf.delay, 0.01)
        self.assertAlmostEqual(buf.next_deadline(), (TS0 + 180000) / 90000 + buf.offset)

    def test_short_gap_keeps_the_offset(self):
        buf = self.jittery()
        offset = buf.offset
        receive(buf, 2, 0.9)
        self.assertEqual(buf.offset, offset)

    def test_three_late_frames_start_a_spurt(self):
        buf = PlayoutBuffer()
        receive(buf, 1, 0.0)
        buf.pop_due(R0 + 0.010)
        offset = buf.offset
        self.assertFalse(receive(buf, 2, 0.05, delay=0.1))
        self.assertFalse(receive(buf, 3, 0.10, delay=0.1))
        self.assertEqual((buf.offset, buf.late), (offset, 2))
        # a terceira já usa o offset novo (d + K v), que chega para ela
        self.assertTrue(receive(buf, 4, 0.15, delay=0.1))
        self.assertAlmostEqual(buf.offset, buf.d + 4.0 * buf.v)
        self.assertGreater(buf.offset - offset, 0.1)    # d subiu e há a margem K v
        self.assertEqual((buf.late, buf.size), (2, 1))

    def test_late_count_must_be_consecutive(self):
        buf = PlayoutBuffer()
        receive(buf, 1, 0.0)
        offset = buf.offset
        for i, delay in enumerate((0.1, 0.1, 0.0, 0.1, 0.1), start=2):
            receive(buf, i, i * 0.05, delay=delay)      # a 4.ª chega a horas
        self.assertEqual((buf.offset, buf.late), (offset, 4))

    def test_reset_starts_over(self):
        buf = self.jittery()
        buf.reset()
        self.assertEqual((buf.size, buf.next_deadline(), buf.d, buf.v), (0, None, 0.0, 0.0))
        # emissão nova, com outra origem de timestamp
        self.assertTrue(buf.push(1, 1234, b"novo", R0 + 9))
        self.assertAlmostEqual(buf.next_deadline(), R0 + 9.010)

    def test_max_delay(self):
        buf = PlayoutBuffer(max_delay=0.2)
        receive(buf, 1, 0.0)
        buf.observe(ts(0.05), R0 + 5.05)            # desvio enorme
        receive(buf, 2, 2.0)
        self.assertGreater(4.0 * buf.v, 0.2)
        self.assertEqual(buf.delay, 0.2)
        self.assertAlmostEqual(buf.offset, buf.d + 0.2)


class ReviewTest(unittest.TestCase):
    def stream(self, buf, first, count, delays=(0.0,)):
        """Imagens a 20/s desde a nº ``first``, com os atrasos dados em ciclo."""
        for i in range(first, first + count):
            receive(buf, i, i * 0.05, delay=delays[i % len(delays)])
            buf.pop_due(R0 + i * 0.05)

    def test_startup_offset_is_reviewed_after_a_second(self):
        buf = exact()
        receive(buf, 0, 0.0)
        buf.observe(ts(0.0), R0 + 0.02)             # v > 0, offset ainda sem margem
        offset = buf.offset
        receive(buf, 1, 0.95)
        self.assertEqual(buf.offset, offset)
        receive(buf, 2, 1.0)
        self.assertAlmostEqual(buf.offset, buf.d + 4.0 * buf.v)
        self.assertGreater(buf.delay, 0.0)

    def test_delay_rises_with_jitter_and_comes_back_down(self):
        buf = PlayoutBuffer()
        self.stream(buf, 0, 100)
        calm = buf.offset
        self.stream(buf, 100, 200, delays=(0.0, 0.08, 0.02, 0.06))
        noisy = buf.offset
        self.assertGreater(noisy - calm, 0.08)
        late = buf.late
        self.stream(buf, 300, 400)                  # sem pausa nenhuma
        self.assertLess(buf.offset - calm, 0.005)
        self.assertEqual(buf.late, late)            # descer não criou tardias

    def lowered(self):
        """Offset alto (0,5 s acima) a um instante de ser revisto para baixo."""
        buf = exact(spurt_every=1.0)
        receive(buf, 0, 0.0)
        base = buf.offset
        buf.offset += 0.5
        receive(buf, 1, 0.90)
        return buf, base

    def test_lowering_does_not_reject_the_frame_that_triggers_it(self):
        buf, base = self.lowered()
        buf.pop_due(R0 + 0.5)
        self.assertTrue(receive(buf, 3, 1.05, delay=0.2))   # a tempo no antigo
        self.assertAlmostEqual(buf.offset, buf.d + 4.0 * buf.v)
        self.assertLess(buf.offset, base + 0.5)
        # nem uma anterior, fora de ordem
        self.assertTrue(receive(buf, 2, 1.0, delay=0.3))
        self.assertEqual(buf.late, 0)
        # as seguintes já contam com o offset novo
        self.assertFalse(receive(buf, 4, 1.10, delay=0.4))
        self.assertEqual(buf.late, 1)

    def test_lowering_keeps_queued_frames_in_order(self):
        buf, base = self.lowered()                  # a nº 1 espera até R0 + 1,40
        self.assertEqual(numbers(buf.pop_due(R0 + 0.6)), [0])
        self.assertTrue(receive(buf, 2, 1.05))      # sozinha saía já em R0 + 1,05
        self.assertLess(buf.offset, base + 0.5)
        self.assertEqual(numbers(buf.pop_due(R0 + 1.39)), [])
        self.assertAlmostEqual(buf.next_deadline(), R0 + 1.40)
        self.assertEqual(numbers(buf.pop_due(buf.next_deadline())), [1, 2])
        self.assertEqual(buf.late, 0)


class OrderTest(unittest.TestCase):
    def test_reordering_is_undone(self):
        buf = PlayoutBuffer(fixed=0.1)
        for n, t, arrival in ((1, 0.0, 0.0), (3, 0.10, 0.11), (2, 0.05, 0.12)):
            self.assertTrue(buf.push(n, ts(t), b"", R0 + arrival))
        self.assertEqual(numbers(buf.pop_due(R0 + 0.099)), [])
        self.assertEqual(numbers(buf.pop_due(R0 + 0.15)), [1, 2])
        self.assertEqual(numbers(buf.pop_due(R0 + 0.20)), [3])
        self.assertEqual((buf.size, buf.late), (0, 0))

    def test_late_frame_is_rejected(self):
        buf = PlayoutBuffer(fixed=0.1)
        receive(buf, 1, 0.0)
        self.assertFalse(receive(buf, 2, 0.05, delay=0.101))
        self.assertEqual((buf.late, buf.size), (1, 1))

    def test_duplicates_are_not_late(self):
        buf = PlayoutBuffer(fixed=0.1)
        self.assertTrue(receive(buf, 1, 0.0))
        self.assertFalse(receive(buf, 1, 0.0))      # ainda em espera
        buf.pop_due(R0 + 0.1)
        self.assertFalse(receive(buf, 1, 0.0, delay=0.2))   # já entregue
        self.assertEqual((buf.late, buf.size), (0, 0))

    def test_never_delivers_behind_the_last_frame(self):
        buf = exact()
        receive(buf, 1, 0.0)
        receive(buf, 3, 0.10)
        self.assertEqual(numbers(buf.pop_due(R0 + 0.10)), [1, 3])
        buf.offset += 1.0                           # mesmo com um offset maior
        self.assertFalse(receive(buf, 2, 0.05, delay=0.1))
        self.assertEqual(buf.late, 1)

    def test_lower_offset_keeps_timestamp_order(self):
        buf = exact()
        receive(buf, 1, 0.0)
        buf.offset += 3.0
        receive(buf, 2, 0.05)                       # espera até R0 + 3,05
        buf.observe(ts(0.05), R0 + 0.05)
        receive(buf, 3, 1.5)                        # surto novo, offset menor
        self.assertEqual(numbers(buf.pop_due(R0 + 2.0)), [1])
        self.assertEqual(numbers(buf.pop_due(R0 + 3.05)), [2, 3])

    def test_timestamp_wraparound(self):
        buf = PlayoutBuffer(fixed=0.5)
        before = 2**32 - 4500
        self.assertTrue(buf.push(1, before, b"a", R0))
        self.assertTrue(buf.push(2, 4500, b"b", R0 + 0.1))     # 0,1 s depois
        self.assertAlmostEqual(buf.next_deadline(), R0 + 0.5)
        self.assertEqual(buf.pop_due(R0 + 0.5), [(1, before, b"a")])
        self.assertAlmostEqual(buf.next_deadline(), R0 + 0.6)
        self.assertEqual(buf.pop_due(R0 + 0.6), [(2, 4500, b"b")])

    def test_reordering_across_the_wrap(self):
        buf = PlayoutBuffer(fixed=0.5)
        self.assertTrue(buf.push(2, 2000, b"", R0))             # já depois da volta
        self.assertTrue(buf.push(1, 2**32 - 2500, b"", R0))     # 0,05 s antes
        self.assertEqual(numbers(buf.pop_due(R0 + 1)), [1, 2])


class FixedTest(unittest.TestCase):
    def test_every_frame_plays_q_after_the_first_reference(self):
        buf = PlayoutBuffer(fixed=0.06)
        for i, delay in enumerate((0.0, 0.05, 0.02)):
            self.assertTrue(receive(buf, i, i * 0.05, delay=delay))
        for i in range(3):
            self.assertAlmostEqual(buf.next_deadline(), R0 + i * 0.05 + 0.06)
            self.assertEqual(numbers(buf.pop_due(buf.next_deadline())), [i])
        self.assertIsNone(buf.next_deadline())
        self.assertEqual(buf.delay, 0.06)

    def test_neither_pause_nor_isolated_late_frames_move_the_offset(self):
        buf = PlayoutBuffer(fixed=0.06)
        receive(buf, 1, 0.0)
        offset = buf.offset
        for i in (2, 3):
            self.assertFalse(receive(buf, i, i * 0.05, delay=0.2))
        receive(buf, 7, 5.0, delay=0.01)
        receive(buf, 8, 20.0)                       # nem a revisão periódica
        self.assertEqual((buf.offset, buf.late), (offset, 2))


class HostileTimestampTest(unittest.TestCase):
    """O timestamp vem da rede: não pode encher a fila com imagens que nunca vencem."""

    def test_far_future_images_are_refused_and_do_not_pile_up(self):
        buf = PlayoutBuffer()
        self.assertTrue(receive(buf, 1, 0.0))
        self.assertFalse(buf.push(2, ts(3600.0), b"x", 0.05))
        self.assertEqual(buf.size, 1)

    def test_persistent_jump_restarts_the_estimate(self):
        buf = PlayoutBuffer(late_resync=3, spurt_every=1e9, spurt_gap=1e9)
        receive(buf, 1, 0.0)
        for i in range(3):
            self.assertFalse(buf.push(2 + i, ts(3600.0 + i * 0.05), b"x", 0.05 * (i + 1)))
        self.assertEqual(buf.size, 0)
        self.assertTrue(buf.push(9, ts(3600.2), b"x", 0.25))


class FixedReanchorTest(unittest.TestCase):
    """Se o atraso da rede sobe de vez, o playout fixo não pode ficar parado para sempre."""

    def test_fixed_mode_reanchors_after_consecutive_late_images(self):
        buf = PlayoutBuffer(fixed=0.06, late_resync=3)
        self.assertTrue(receive(buf, 1, 0.0))
        results = [receive(buf, 2 + i, 0.05 * (i + 1), delay=0.2) for i in range(6)]
        self.assertEqual(results, [False, False, True, True, True, True])
        self.assertEqual(buf.late, 2)

    def test_isolated_late_image_does_not_reanchor(self):
        buf = PlayoutBuffer(fixed=0.06)
        receive(buf, 1, 0.0)
        offset = buf.offset
        self.assertFalse(receive(buf, 2, 0.05, delay=0.2))
        self.assertTrue(receive(buf, 3, 0.10))
        self.assertEqual(buf.offset, offset)


if __name__ == "__main__":
    unittest.main()
