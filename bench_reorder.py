"""Benchmark and equivalence report for the bounded reorder window.

Runs three checks on deterministic, seeded traffic:

1. Reference equivalence -- every byte cut of reordered streams reproduces the
   in-order reference's per-channel delivery and cancellation results.
2. Capacity/failure semantics -- cached bytes stay inside the configured window
   capacity and out-of-span frames fail with a stable error across every cut.
3. Latency -- per-gap-fill release latency in the reorder path is paired with
   the END-frame completion latency of the strict in-order reference, and the
   median difference is reported alongside whole-stream processing medians.

Usage: ``python3 bench_reorder.py`` (Python standard library only).
"""
import json

from adc012.reorder_check import (build_scenario, check_cuts,
                                   compare_latency, overflow_probe, run_suite)


def equivalence_report():
    results = run_suite(seeds=range(1, 25), exhaustive=True)
    total_cuts = sum(len(r.cut_outputs) for r in results)
    return {
        "scenarios": len(results),
        "byte_cuts_checked": total_cuts,
        "all_chunk_invariant": all(r.chunk_invariant for r in results),
        "all_per_channel_matches_reference":
            all(r.per_channel_matches for r in results),
        "global_order_matches_single_interleave":
            sum(r.global_matches_reference for r in results),
        "capacity_respected": all(
            r.final_session.stats.peak_pending_bytes
            <= r.scenario.config.window_bytes
            and r.final_session.stats.peak_pending_frames
            <= r.scenario.config.window_frames
            for r in results),
        "totals": {
            "gap_fills": sum(len(r.final_session.stats.gap_fills)
                             for r in results),
            "identical_retransmits": sum(
                r.final_session.stats.identical_retransmits for r in results),
            "late_epoch_frames": sum(
                r.final_session.stats.late_epoch_frames for r in results),
            "cancel_purged_frames": sum(
                r.final_session.stats.discarded_after_cancel_frames
                for r in results),
            "epoch_purged_frames": sum(
                r.final_session.stats.discarded_on_epoch_frames
                for r in results),
        },
    }


def primary_scenario_report():
    scenario = build_scenario(
        20261209, name="reorder-primary", channels=(1, 2, 3),
        window_frames=6, window_bytes=4096,
        messages_per_epoch=(4, 8), cancel_probability=0.6,
        reopen_probability=0.6, retransmit_probability=0.7)
    check = check_cuts(scenario, exhaustive=False)
    latency = compare_latency(scenario, repetitions=9, chunk_size=31)
    stats = check.final_session.stats.to_dict()
    return {
        "scenario": scenario.name,
        "seed": scenario.seed,
        "wire_bytes": len(scenario.wire_bytes),
        "canonical_bytes": len(scenario.canonical_bytes),
        "config": scenario.config.to_dict(),
        "cut_check": {
            "sampled_cuts": len(check.cut_outputs),
            "chunk_invariant": check.chunk_invariant,
            "per_channel_matches_reference": check.per_channel_matches,
            "global_matches_reference": check.global_matches_reference,
        },
        "window_high_water": {
            "peak_pending_frames_per_channel": stats["peak_pending_frames"],
            "peak_pending_bytes_per_channel": stats["peak_pending_bytes"],
            "peak_total_pending_frames": stats["peak_total_pending_frames"],
            "peak_total_pending_bytes": stats["peak_total_pending_bytes"],
        },
        "counters": {k: stats[k] for k in (
            "frames_decoded", "frames_released", "frames_buffered",
            "identical_retransmits", "late_epoch_frames",
            "discarded_after_cancel_frames",
            "discarded_after_cancel_bytes",
            "discarded_on_epoch_frames", "discarded_on_epoch_bytes",
            "overflow_events", "conflict_events", "gap_fill_count")},
        "latency": latency.to_dict(),
        "gap_fill_samples_ms": [
            round(record.release_ms, 6)
            for record in check.final_session.stats.gap_fills][:20],
    }


def main():
    report = {
        "tool": "adc012 reorder window benchmark",
        "python": "stdlib-only",
        "equivalence_suite": equivalence_report(),
        "primary": primary_scenario_report(),
        "overflow_semantics": overflow_probe(window_frames=2),
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
