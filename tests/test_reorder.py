"""Tests for the bounded reorder window and its reference equivalence."""
import random
import unittest

from adc012.consumer import ReceiptSink, drain
from adc012.protocol_v2 import CANCEL, END, OPEN, FrameV2, encode
from adc012.reorder import (ConflictingReplayError, ReorderConfig,
                            ReorderIncompleteError, ReorderSession,
                            ReorderWindow, ReorderWindowExceeded,
                            parse_reordered)
from adc012.reorder_check import (build_scenario, check_cuts, compare_latency,
                                  overflow_probe, reference_trace, run_suite)


def encoded(frames):
    return b"".join(encode(frame) for frame in frames)


def run_all_cuts(wire: bytes, config: ReorderConfig, *, trace: bool = False):
    """Run a fresh ReorderSession at every two-byte cut and byte-at-a-time."""
    results = []
    for cut in range(len(wire) + 1):
        session = ReorderSession(config=config)
        session.feed(wire[:cut])
        session.feed(wire[cut:])
        session.finish()
        results.append(session)
    byte_session = ReorderSession(config=config)
    for byte in wire:
        byte_session.feed(bytes((byte,)))
    byte_session.finish()
    if trace:
        return results, byte_session
    return results, byte_session


class ReorderEquivalenceTests(unittest.TestCase):
    def test_single_channel_reorder_matches_ordered_reference_at_every_cut(self):
        canonical = [
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 0, END, b"msg0"),
            FrameV2(1, 1, 1, 0, b"hel"),
            FrameV2(1, 1, 2, END, b"lo"),
            FrameV2(1, 1, 3, 0, b"wor"),
            FrameV2(1, 1, 4, END, b"ld!"),
        ]
        # Wire order: seq2 (END "lo") and seq3 ("wor") arrive first, then the
        # hole chain seq0..4 closes.  Window span 4 admits every arrival.
        wire_frames = [
            canonical[0],
            canonical[3],  # seq2 END b"lo"
            canonical[4],  # seq3 b"wor"
            canonical[2],  # seq1 b"hel"
            canonical[1],  # seq0 END b"msg0"
            canonical[5],  # seq4 END b"ld!"
        ]
        wire = encoded(wire_frames)
        config = ReorderConfig(window_frames=4, window_bytes=4096)

        ref_pending, ref_log = reference_trace(canonical)
        self.assertEqual([m.payload for m in ref_log],
                         [b"msg0", b"hello", b"world!"])

        sessions, byte_session = run_all_cuts(wire, config, trace=True)
        expected_payloads = [b"msg0", b"hello", b"world!"]
        for cut, session in enumerate(sessions):
            self.assertEqual([m.payload for m in session.delivery_log],
                             expected_payloads, f"cut {cut}")
            self.assertEqual(
                [m.payload for m in session.delivery.pending()],
                expected_payloads, f"pending at cut {cut}")
        self.assertEqual([m.payload for m in byte_session.delivery_log],
                         expected_payloads)
        # The gap fill drains the chain that was cached before seq4 arrived.
        gap_fills = byte_session.stats.gap_fills
        self.assertEqual(len(gap_fills), 1)
        self.assertEqual(gap_fills[0].released_sequences, (0, 1, 2, 3))
        self.assertGreaterEqual(gap_fills[0].release_ns, 0)

    def test_cancel_result_matches_reference_under_reorder_and_cuts(self):
        canonical = [
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 0, END, b"a0"),
            FrameV2(1, 1, 1, 0, b"b-"),
            FrameV2(1, 1, 2, END, b"b0"),
            FrameV2(1, 1, 3, CANCEL),
        ]
        # CANCEL (seq3) and the last data frame arrive before the gap closes.
        wire_frames = [canonical[0], canonical[4], canonical[3],
                       canonical[2], canonical[1]]
        wire = encoded(wire_frames)
        config = ReorderConfig(window_frames=4, window_bytes=4096)

        ref_pending, ref_log = reference_trace(canonical)
        self.assertEqual(ref_pending, ())  # cancel removes both epoch msgs
        self.assertEqual([m.payload for m in ref_log], [b"a0", b"b-b0"])

        sessions, byte_session = run_all_cuts(wire, config, trace=True)
        for cut, session in enumerate(sessions):
            self.assertEqual(tuple(session.delivery.pending()), (),
                             f"cancel pending at cut {cut}")
            self.assertEqual([m.payload for m in session.delivery_log],
                             [b"a0", b"b-b0"], f"log at cut {cut}")
            window = session.window(1)
            self.assertEqual(window.state, ReorderWindow.ACTIVE)
            self.assertEqual(window.pending_frames, 0)
            self.assertEqual(session.stats.discarded_after_cancel_frames, 0)
        self.assertEqual([m.payload for m in byte_session.delivery_log],
                         [b"a0", b"b-b0"])

    def test_multi_channel_random_suite_all_cuts_match_reference(self):
        results = run_suite(seeds=range(1, 21), exhaustive=True)
        self.assertEqual(len(results), 20)
        saw_gap_fill = False
        saw_late = False
        saw_duplicate = False
        for result in results:
            self.assertTrue(result.chunk_invariant, result.scenario.name)
            self.assertTrue(result.per_channel_matches, result.scenario.name)
            stats = result.final_session.stats
            self.assertLessEqual(stats.peak_pending_bytes,
                                result.scenario.config.window_bytes)
            self.assertLessEqual(stats.peak_pending_frames,
                                 result.scenario.config.window_frames)
            saw_gap_fill |= bool(stats.gap_fills)
            saw_late |= stats.late_epoch_frames > 0
            saw_duplicate |= stats.identical_retransmits > 0
        self.assertTrue(saw_gap_fill)
        self.assertTrue(saw_late)
        self.assertTrue(saw_duplicate)

    def test_random_multi_chunk_segmentations_are_invariant(self):
        rng = random.Random(20261210)
        matrices = 0
        for seed in range(12):
            window_frames = rng.randint(1, 8)
            window_bytes = rng.choice([128, 512, 2048])
            scenario = build_scenario(seed * 4099 + 1, channels=(1, 2),
                                       window_frames=window_frames,
                                       window_bytes=window_bytes)
            data = scenario.wire_bytes
            baseline = ReorderSession(config=scenario.config)
            try:
                baseline.feed(data)
                baseline.finish()
            except ReorderWindowExceeded:
                continue
            expected_pending = tuple(baseline.delivery.pending())
            expected_log = baseline.delivery_log
            for _ in range(4):
                sizes = []
                pos = 0
                while pos < len(data):
                    step = rng.randint(1, max(1, min(40, len(data) - pos)))
                    sizes.append(step)
                    pos += step
                session = ReorderSession(config=scenario.config)
                offset = 0
                for size in sizes:
                    session.feed(data[offset:offset + size])
                    offset += size
                session.finish()
                self.assertEqual(tuple(session.delivery.pending()),
                                 expected_pending)
                self.assertEqual(session.delivery_log, expected_log)
                self.assertLessEqual(session.stats.peak_pending_bytes,
                                     window_bytes)
                self.assertLessEqual(session.stats.peak_pending_frames,
                                     window_frames)
                matrices += 1
        self.assertGreater(matrices, 0)

    def test_restore_at_every_byte_boundary_preserves_reorder_state(self):
        scenario = build_scenario(20261209, channels=(1, 2), window_frames=5)
        baseline = check_cuts(scenario, exhaustive=False)
        expected = tuple(baseline.cut_outputs[0])
        data = scenario.wire_bytes
        config = scenario.config
        for cut in range(len(data) + 1):
            session = ReorderSession(config=config)
            session.feed(data[:cut])
            restored = ReorderSession.restore(session.export_state())
            restored.feed(data[cut:])
            restored.finish()
            self.assertEqual(tuple(restored.delivery.pending()), expected,
                             f"restore cut {cut}")

    def test_consumer_drain_and_ack_work_through_reorder_session(self):
        frames = [
            FrameV2(3, 1, 0, OPEN),
            FrameV2(3, 1, 1, END, b"second"),
            FrameV2(3, 1, 0, END, b"first"),
        ]
        session = ReorderSession(config=ReorderConfig(window_frames=3))
        session.feed(encoded(frames))
        session.finish()
        sink = ReceiptSink()
        self.assertEqual(drain(session, sink), 2)
        self.assertEqual([payload for _, payload in sink.receipts],
                         [b"first", b"second"])
        self.assertEqual(drain(session, sink), 0)
        self.assertFalse(session.delivery.acknowledge((3, 1, 0)))


class ReplayAndEpochTests(unittest.TestCase):
    def test_identical_retransmission_of_buffered_frame_is_absorbed(self):
        session = ReorderSession(config=ReorderConfig(window_frames=4))
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 1, END, b"cached"),
            FrameV2(1, 1, 1, END, b"cached"),  # identical re-send
        ]))
        # seq0 missing -> seq1 stays buffered; duplicate absorbed.
        self.assertEqual(session.delivery.pending(), ())
        self.assertEqual(session.stats.identical_retransmits, 1)
        session.feed(encode(FrameV2(1, 1, 0, 0, b"head-")))
        session.finish()
        self.assertEqual([m.payload for m in session.delivery_log],
                         [b"head-cached"])
        self.assertEqual(session.stats.identical_retransmits, 1)

    def test_conflicting_retransmission_of_buffered_frame_raises(self):
        session = ReorderSession(config=ReorderConfig(window_frames=4))
        session.feed(encode(FrameV2(1, 1, 0, OPEN))
                     + encode(FrameV2(1, 1, 2, 0, b"original")))
        with self.assertRaises(ConflictingReplayError) as ctx:
            session.feed(encode(FrameV2(1, 1, 2, 0, b"changed!")))
        self.assertEqual((ctx.exception.channel, ctx.exception.epoch,
                          ctx.exception.sequence), (1, 1, 2))
        self.assertEqual(session.stats.conflict_events, 1)
        # The original buffered fragment is untouched.
        window = session.window(1)
        self.assertEqual(window.buffer[2].payload, b"original")
        self.assertEqual(window.pending_bytes, len(b"original"))

    def test_conflicting_retransmission_after_release_raises(self):
        session = ReorderSession()
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 0, END, b"ok"),
        ]))
        self.assertEqual([m.payload for m in session.delivery_log], [b"ok"])
        with self.assertRaises(ConflictingReplayError):
            session.feed(encode(FrameV2(1, 1, 0, END, b"tampered")))
        self.assertEqual([m.payload for m in session.delivery_log], [b"ok"])

    def test_old_epoch_late_frames_are_checked_and_never_mixed(self):
        session = ReorderSession()
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 0, 0, b"old-part"),
        ]))
        session.feed(encode(FrameV2(1, 2, 0, OPEN)))
        # Late frame from epoch 1 (sequence space overlaps epoch 2).
        session.feed(encode(FrameV2(1, 1, 1, END, b"late")))
        self.assertEqual(session.stats.late_epoch_frames, 1)
        self.assertEqual(session.stats.late_epoch_events[0]["epoch"], 1)
        self.assertEqual(session.delivery.pending(), ())
        session.feed(encode(FrameV2(1, 2, 0, END, b"new")))
        session.finish()
        self.assertEqual([m.payload for m in session.delivery_log], [b"new"])


class WindowCapacityAndFailureTests(unittest.TestCase):
    def test_sequence_span_overflow_has_stable_semantics_across_cuts(self):
        probe = overflow_probe(window_frames=2)
        self.assertTrue(probe["stable_across_cuts"], probe)
        self.assertEqual(probe["exception"], "ReorderWindowExceeded")
        self.assertEqual(probe["reason"], "sequence_span")
        self.assertEqual(probe["sequence"], 5)

        session = ReorderSession(config=ReorderConfig(window_frames=2))
        session.feed(encode(FrameV2(1, 1, 0, OPEN)))
        with self.assertRaises(ReorderWindowExceeded) as ctx:
            session.feed(encode(FrameV2(1, 1, 4, 0, b"far")))
        exc = ctx.exception
        self.assertEqual(exc.reason, "sequence_span")
        self.assertEqual(exc.sequence, 4)
        self.assertEqual(exc.cursor, 0)
        self.assertEqual(exc.window_frames, 2)
        self.assertIn("sequence_span", exc.to_dict()["reason"])
        # The rejected frame was not cached; the window is still consistent.
        self.assertEqual(session.window(1).pending_frames, 0)

    def test_byte_capacity_overflow_is_distinct_and_bounded(self):
        config = ReorderConfig(window_frames=4, window_bytes=8)
        session = ReorderSession(config=config)
        session.feed(encode(FrameV2(1, 1, 0, OPEN)))
        # seq2 retained with exactly 8 bytes: admitted at the capacity edge.
        session.feed(encode(FrameV2(1, 1, 2, 0, b"12345678")))
        self.assertEqual(session.window(1).pending_bytes, 8)
        with self.assertRaises(ReorderWindowExceeded) as ctx:
            session.feed(encode(FrameV2(1, 1, 1, 0, b"ab")))
        self.assertEqual(ctx.exception.reason, "byte_capacity")
        self.assertEqual(ctx.exception.pending_bytes, 8)
        self.assertEqual(ctx.exception.window_bytes, 8)

    def test_pending_bytes_never_exceed_configured_capacity_on_success(self):
        rejected = 0
        for seed in range(10):
            scenario = build_scenario(seed * 104729 + 7,
                                      window_frames=6, window_bytes=24)
            # A tiny capacity forces byte-capacity rejections on some seeds;
            # every successful run must still respect the bound exactly.
            session = ReorderSession(config=scenario.config)
            try:
                session.feed(scenario.wire_bytes)
                session.finish()
            except ReorderWindowExceeded:
                rejected += 1
                continue
            self.assertLessEqual(session.stats.peak_pending_bytes, 24)
            for window in session._windows.values():
                self.assertLessEqual(window.pending_bytes, 24)
        self.assertGreater(rejected, 0)

    def test_invalid_config_rejected(self):
        with self.assertRaises(ValueError):
            ReorderConfig(window_frames=0)
        with self.assertRaises(ValueError):
            ReorderConfig(window_bytes=-1)

    def test_finish_reports_unfilled_gap_and_truncated_frame(self):
        session = ReorderSession(config=ReorderConfig(window_frames=4))
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 2, END, b"later"),  # seq0/seq1 never arrive
        ]))
        with self.assertRaises(ReorderIncompleteError):
            session.finish()

        truncated = ReorderSession()
        truncated.feed(encode(FrameV2(1, 1, 0, END, b"x"))[:-3])
        with self.assertRaises(ValueError):
            truncated.finish()


class TeardownLeakTests(unittest.TestCase):
    def test_cancel_purges_cached_fragments_that_cannot_reach_next_message(self):
        session = ReorderSession(config=ReorderConfig(window_frames=5,
                                                      window_bytes=65536))
        stream = encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 0, END, b"zero"),
            FrameV2(1, 1, 4, 0, b"future-bytes"),  # cached past cancel
            FrameV2(1, 1, 3, CANCEL),             # cancel arrives early
            FrameV2(1, 1, 1, 0, b"par-"),
            FrameV2(1, 1, 2, END, b"one"),
        ])
        session.feed(stream)
        # The ordered chain releases seq0..3; cancel cancels epoch 1 and the
        # still-cached seq4 fragment is purged.
        self.assertEqual(
            [m.payload for m in session.delivery_log],
            [b"zero", b"par-one"])
        self.assertEqual(tuple(session.delivery.pending()), ())
        self.assertEqual(session.stats.discarded_after_cancel_frames, 1)
        self.assertEqual(session.stats.discarded_after_cancel_bytes,
                         len(b"future-bytes"))

        # A new generation's message must contain only its own fragments.
        session.feed(encoded([
            FrameV2(1, 2, 0, OPEN),
            FrameV2(1, 2, 0, END, b"next"),
        ]))
        session.finish()
        self.assertEqual([m.payload for m in session.delivery_log],
                         [b"zero", b"par-one", b"next"])
        self.assertEqual(
            [m.payload for m in session.delivery.pending()], [b"next"])
        self.assertEqual(session.pending_bytes(1), 0)

    def test_explicit_window_close_discards_cache(self):
        session = ReorderSession(config=ReorderConfig(window_frames=4))
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 2, END, b"two"),
            FrameV2(1, 1, 1, END, b"one"),
        ]))
        self.assertEqual(session.pending_bytes(1), len(b"two") + len(b"one"))
        frames, bytes_ = session.close_window(1)
        self.assertEqual((frames, bytes_), (2, len(b"two") + len(b"one")))
        self.assertEqual(session.stats.discarded_on_close_frames, 2)
        self.assertEqual(session.window(1).state, ReorderWindow.CLOSED)
        self.assertEqual(session.pending_bytes(1), 0)

        # After close the window bypasses reordering; the strict session
        # accepts the cursor frame and delivers a clean message.
        session.feed(encode(FrameV2(1, 1, 0, END, b"fresh")))
        session.finish()
        self.assertEqual([m.payload for m in session.delivery_log], [b"fresh"])

    def test_epoch_rollover_discards_old_window(self):
        session = ReorderSession(config=ReorderConfig(window_frames=4))
        session.feed(encoded([
            FrameV2(1, 1, 0, OPEN),
            FrameV2(1, 1, 2, END, b"old-two"),
        ]))
        self.assertEqual(session.stats.discarded_on_epoch_frames, 0)
        session.feed(encode(FrameV2(1, 2, 0, OPEN)))
        self.assertEqual(session.stats.discarded_on_epoch_frames, 1)
        self.assertEqual(session.stats.discarded_on_epoch_bytes,
                         len(b"old-two"))
        session.feed(encode(FrameV2(1, 2, 0, END, b"new")))
        session.finish()
        self.assertEqual([m.payload for m in session.delivery_log], [b"new"])


class MetricsAndApiTests(unittest.TestCase):
    def test_latency_comparison_records_gap_fill_delta(self):
        scenario = build_scenario(777, channels=(1,), window_frames=4,
                                  messages_per_epoch=(2, 4))
        comparison = compare_latency(scenario, repetitions=3)
        self.assertGreater(len(comparison.gap_fill_ms), 0)
        self.assertGreater(len(comparison.reference_delivery_ms), 0)
        report = comparison.to_dict()
        self.assertIsNotNone(report["median_latency_delta_ms"])
        self.assertGreaterEqual(report["gap_fill_delivery"]["count"], 1)
        self.assertGreaterEqual(report["reference_total_median_ms"], 0)
        self.assertGreaterEqual(report["reorder_total_median_ms"], 0)

    def test_parse_reordered_convenience(self):
        scenario = build_scenario(5, channels=(1,), window_frames=3,
                                  messages_per_epoch=(1, 2))
        messages = parse_reordered(scenario.wire_bytes, scenario.config)
        reference = reference_trace(scenario.canonical)[0]
        # Single channel: global delivery order is the sequence order.
        self.assertEqual(tuple(messages), reference)

    def test_report_is_json_serializable(self):
        import json
        session = ReorderSession(config=ReorderConfig(window_frames=3,
                                                      window_bytes=128))
        session.feed(encoded([
            FrameV2(2, 1, 0, OPEN),
            FrameV2(2, 1, 1, END, b"ab"),
            FrameV2(2, 1, 0, END, b"cd"),
        ]))
        session.finish()
        report = session.report()
        text = json.dumps(report, ensure_ascii=False)
        self.assertIn("gap_fills", text)
        self.assertEqual(report["config"]["window_frames"], 3)


if __name__ == "__main__":
    unittest.main()
