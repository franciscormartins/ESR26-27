# Validação das opções da linha de comandos (sem abrir sockets).
# PYTHONPATH=src python3 -m unittest tests.test_cli -v
import contextlib
import io
import unittest

from ott import cli


class RouteTtlOptionTest(unittest.TestCase):
    def assert_rejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(list(argv))

    def test_ttl_must_exceed_announce_interval(self):
        self.assert_rejected("--route-ttl", "5", "--announce-interval", "5")
        self.assert_rejected("--route-ttl", "2", "--announce-interval", "5")

    def test_ttl_must_be_finite(self):
        self.assert_rejected("--route-ttl", "inf")
        self.assert_rejected("--route-ttl", "nan")

    def test_announce_interval_is_validated_on_every_node(self):
        self.assert_rejected("--announce-interval", "0")

    def test_parser_default_leaves_ttl_derived_from_interval(self):
        args = cli.build_parser().parse_args([])
        self.assertIsNone(args.route_ttl)
        self.assertEqual(args.announce_interval, 5.0)


class RouteTestOptionTest(unittest.TestCase):
    def assert_rejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(list(argv))

    def test_off_by_default(self):
        self.assertEqual(cli.build_parser().parse_args([]).route_test, 0)

    def test_interval_is_validated(self):
        for value in ("-1", "inf", "nan"):
            self.assert_rejected("--route-test", value, "--publish-flow", "f")

    def test_only_a_server_can_generate_tests(self):
        self.assert_rejected("--route-test", "5")


class LiveOptionTest(unittest.TestCase):
    def test_live_defaults_to_two_seconds(self):
        parser = cli.build_parser()
        self.assertIsNone(parser.parse_args([]).live)
        self.assertEqual(parser.parse_args(["--live"]).live, 2.0)
        self.assertEqual(parser.parse_args(["--live", "0.5"]).live, 0.5)

    def test_live_interval_is_validated(self):
        for value in ("0", "-1", "nan", "inf"):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                cli.main(["--live", value])

    def test_log_dir_number_can_be_the_last_argument(self):
        args = cli.build_parser().parse_args(
            ["-i", "O5", "-b", "10.0.18.20", "--live", "--log-dir", "/x/2026-11-17-3"])
        self.assertEqual((args.live, args.log_dir, args.neighbors),
                         (2.0, "/x/2026-11-17-3", []))


class GuiOptionTest(unittest.TestCase):
    def test_gui_needs_a_subscription(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(["--gui"])

    def test_gui_is_off_by_default(self):
        self.assertFalse(cli.build_parser().parse_args([]).gui)


class PublishFlowOptionTest(unittest.TestCase):
    def assert_rejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(list(argv))

    def test_empty_flow_or_video_is_rejected(self):
        self.assert_rejected("--publish-flow", "=filme.Mjpeg")
        self.assert_rejected("--publish-flow", "filme_a=")

    def test_same_flow_twice_is_rejected(self):
        self.assert_rejected("--publish-flow", "filme_a", "--publish-flow", "filme_a=outro")

    def test_missing_video_file_is_rejected(self):
        self.assert_rejected("--publish-flow", "filme_b=/nao/existe.Mjpeg")

    def test_flow_with_video_is_accepted_by_the_parser(self):
        args = cli.build_parser().parse_args(
            ["--publish-flow", "filme_a", "--publish-flow", "filme_b=b.Mjpeg"])
        self.assertEqual(args.publish_flow, ["filme_a", "filme_b=b.Mjpeg"])


class SubscribeOptionTest(unittest.TestCase):
    """``--subscribe SERVIDOR:FLUXO`` ou só ``FLUXO`` (D38); validado antes de abrir sockets."""

    def assert_rejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(list(argv))

    def test_malformed_values_are_rejected(self):
        for value in ("S1:", ":filme_a", "S1:a:b", "*", "*:filme_a"):
            with self.subTest(value=value):
                self.assert_rejected("--subscribe", value)

    def test_repeated_or_overlapping_subscriptions_are_rejected(self):
        self.assert_rejected("--subscribe", "S1:filme_a", "--subscribe", "S1:filme_a")
        self.assert_rejected("--subscribe", "filme_c", "--subscribe", "filme_c")
        self.assert_rejected("--subscribe", "filme_c", "--subscribe", "S2:filme_c")


class StreamingExtrasOptionTest(unittest.TestCase):
    """``--fragment``, ``--fec`` (servidor) e ``--playout`` (cliente), validados antes dos sockets."""

    def assert_rejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(list(argv))

    def parse(self, *argv):
        return cli.build_parser().parse_args(list(argv))

    def test_everything_is_off_by_default(self):
        args = self.parse()
        self.assertEqual((args.fragment, args.fec, args.playout, args.playout_k),
                         (0, False, None, 4.0))

    def test_values(self):
        self.assertEqual(self.parse("--fragment").fragment, 1400)
        self.assertEqual(self.parse("--fragment", "64").fragment, 64)
        self.assertTrue(self.parse("--fec").fec)
        self.assertEqual(self.parse("--playout", "adaptive").playout, "adaptive")
        self.assertEqual(self.parse("--playout", "60").playout, 0.06)
        self.assertEqual(self.parse("--playout", "2000").playout, 2.0)

    def test_server_options_need_a_published_flow(self):
        self.assert_rejected("--fragment")
        self.assert_rejected("--fec", "--subscribe", "S1:filme_a")

    def test_fragment_size_is_validated(self):
        for value in ("63", "1401", "x"):
            self.assert_rejected("--publish-flow", "f", "--fragment", value)

    def test_receiver_report_is_validated(self):
        self.assertEqual(self.parse().receiver_report, 0)
        self.assertEqual(self.parse("--receiver-report", "2.5").receiver_report, 2.5)
        self.assert_rejected("--receiver-report", "5")          # sem --subscribe
        for value in ("-1", "nan", "inf", "x"):
            with self.subTest(value=value):
                self.assert_rejected("--subscribe", "S1:filme_a", "--receiver-report", value)

    def test_playout_is_validated(self):
        self.assert_rejected("--playout", "adaptive")          # sem --subscribe
        for value in ("0", "-1", "2001", "nan", "inf", "fixo"):
            with self.subTest(value=value):
                self.assert_rejected("--subscribe", "S1:filme_a", "--playout", value)
        for value in ("-1", "nan", "inf"):
            with self.subTest(k=value):
                self.assert_rejected("--subscribe", "S1:filme_a", "--playout-k", value)


if __name__ == "__main__":
    unittest.main()
