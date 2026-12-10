"""Deterministic reorder scenarios and reference-equivalence checks.

The harness builds two views of the same logical traffic:

* ``canonical`` is the in-order frame list (OPEN first, sequenced frames in
  sequence order, CANCEL at the end of an epoch, newer epochs after reopen,
  late old-generation frames at the tail).  Feeding its encoded bytes to the
  strict :class:`~adc012.session.Session` is the "按序输入参考".
* ``wire`` is a bounded-window permutation of each epoch's sequenced frames,
  with identical retransmissions inserted and late old-epoch frames placed
  after a newer OPEN.  Its encoded bytes drive :class:`ReorderSession`.

Every byte cut of the wire must reproduce the same delivery tuple, and the
per-channel delivery/cancel projection must equal the ordered reference.
"""
from __future__ import annotations

import random
import statistics
import time
from dataclasses import dataclass, field

from .protocol_v2 import CANCEL, END, OPEN, FrameV2, encode
from .reorder import (GapFillRecord, ReorderConfig, ReorderSession,
                       ReorderWindowExceeded)
from .session import Session


# ---------------------------------------------------------------------------
# Scenario generation
# ---------------------------------------------------------------------------

def _payload(rng: random.Random, limit: int = 10) -> bytes:
    return bytes(rng.randrange(0x20, 0x7F) for _ in range(rng.randint(1, limit)))


def bounded_permuted(frames: list[FrameV2], rng: random.Random,
                     window_frames: int) -> list[FrameV2]:
    """Permute consecutive-sequence frames so every emission stays in window.

    At each step the release cursor is the smallest sequence not yet emitted;
    the next frame is chosen among ``[cursor, cursor + window_frames]``.
    This is exactly the admission rule of :class:`ReorderWindow`, so a
    generated permutation can never overflow the span.
    """
    by_sequence = {frame.sequence: frame for frame in frames}
    count = len(frames)
    sent: set[int] = set()
    out: list[FrameV2] = []
    while len(sent) < count:
        cursor = next(seq for seq in range(count) if seq not in sent)
        high = min(count - 1, cursor + window_frames)
        choices = [seq for seq in range(cursor, high + 1) if seq not in sent]
        chosen = rng.choice(choices)
        sent.add(chosen)
        out.append(by_sequence[chosen])
    return out


def insert_retransmits(frames: list[FrameV2], rng: random.Random,
                       probability: float) -> list[FrameV2]:
    """Insert byte-identical copies of frames already emitted.

    A retransmission can only repeat a frame that has already appeared on the
    wire, so copies are appended right after an original (or another emitted
    frame); they never introduce a sequence ahead of its first occurrence.
    """
    out: list[FrameV2] = []
    for frame in frames:
        out.append(frame)
        if rng.random() < probability:
            out.append(rng.choice(out))
        if rng.random() < probability * 0.25:
            out.append(rng.choice(out))
    return out


def round_robin_merge(lists: list[list[FrameV2]]) -> list[FrameV2]:
    """Interleave per-channel frame lists round-robin (channel isolation)."""
    queues = [list(items) for items in lists]
    merged: list[FrameV2] = []
    while any(queues):
        for queue in queues:
            if queue:
                merged.append(queue.pop(0))
    return merged


@dataclass
class Scenario:
    name: str
    canonical: list[FrameV2]
    wire: list[FrameV2]
    config: ReorderConfig
    seed: int

    @property
    def canonical_bytes(self) -> bytes:
        return b"".join(encode(frame) for frame in self.canonical)

    @property
    def wire_bytes(self) -> bytes:
        return b"".join(encode(frame) for frame in self.wire)


def build_scenario(seed: int, *, name: str | None = None,
                    channels: tuple[int, ...] = (1, 2),
                    window_frames: int = 4, window_bytes: int = 2048,
                    messages_per_epoch: tuple[int, int] = (1, 3),
                    cancel_probability: float = 0.55,
                    reopen_probability: float = 0.5,
                    retransmit_probability: float = 0.55,
                    late_epoch: bool = True) -> Scenario:
    rng = random.Random(seed)
    config = ReorderConfig(window_frames=window_frames,
                          window_bytes=window_bytes)
    canonical_by_channel: dict[int, list[FrameV2]] = {}
    wire_by_channel: dict[int, list[FrameV2]] = {}

    for channel in channels:
        canonical: list[FrameV2] = []
        wire: list[FrameV2] = []
        epoch = 1

        def build_epoch(epoch_id: int) -> tuple[FrameV2, list[FrameV2], int]:
            open_frame = FrameV2(channel, epoch_id, 0, OPEN)
            sequenced: list[FrameV2] = []
            sequence = 0
            message_count = rng.randint(*messages_per_epoch)
            for _ in range(message_count):
                fragment_count = rng.randint(1, 3)
                chunks = [_payload(rng) for _ in range(fragment_count)]
                for index, chunk in enumerate(chunks):
                    flags = END if index == fragment_count - 1 else 0
                    sequenced.append(FrameV2(channel, epoch_id, sequence,
                                             flags, chunk))
                    sequence += 1
            return open_frame, sequenced, sequence

        open_frame, sequenced, next_sequence = build_epoch(epoch)
        canonical.append(open_frame)
        canonical.extend(sequenced)

        epoch_sequence = list(sequenced)
        if rng.random() < cancel_probability:
            cancel = FrameV2(channel, epoch, next_sequence, CANCEL)
            canonical.append(cancel)
            epoch_sequence.append(cancel)

        permuted = bounded_permuted(epoch_sequence, rng, window_frames)
        wire.extend([open_frame,
                     *insert_retransmits(permuted, rng,
                                        retransmit_probability)])

        reopened = rng.random() < reopen_probability
        old_epoch = epoch
        if reopened:
            epoch += 1
            open2, sequenced2, next2 = build_epoch(epoch)
            canonical.append(open2)
            canonical.extend(sequenced2)

            epoch2_sequence = list(sequenced2)
            if rng.random() < cancel_probability:
                cancel2 = FrameV2(channel, epoch, next2, CANCEL)
                canonical.append(cancel2)
                epoch2_sequence.append(cancel2)

            permuted2 = bounded_permuted(epoch2_sequence, rng, window_frames)
            wire.extend([open2,
                         *insert_retransmits(permuted2, rng,
                                             retransmit_probability)])

            if late_epoch and rng.random() < 0.8:
                # A late frame from the superseded generation, arriving after
                # the newer OPEN on this channel.  The strict reference drops
                # it too when it sits at the tail of the canonical stream.
                late = FrameV2(channel, old_epoch,
                               rng.randrange(0, max(1, next_sequence)), END,
                               b"late-old-generation")
                wire.append(late)
                canonical.append(late)

        canonical_by_channel[channel] = canonical
        wire_by_channel[channel] = wire

    canonical = round_robin_merge(
        [canonical_by_channel[ch] for ch in channels])
    wire_frames = round_robin_merge(
        [wire_by_channel[ch] for ch in channels])
    return Scenario(name=name or f"scenario-{seed}", canonical=canonical,
                    wire=wire_frames, config=config, seed=seed)


# ---------------------------------------------------------------------------
# Reference and cut-equivalence checks
# ---------------------------------------------------------------------------

def reference_output(canonical_frames: list[FrameV2],
                     max_message: int = 1 << 20):
    session = Session(max_message=max_message)
    session.feed(b"".join(encode(frame) for frame in canonical_frames))
    session.finish()
    return tuple(session.delivery.pending())


def reference_trace(canonical_frames: list[FrameV2],
                    max_message: int = 1 << 20):
    """Run the strict in-order reference with a full publish log.

    Returns ``(final_pending, published_log)``; the log keeps messages that
    were later removed by a cancel so delivery order can be compared exactly.
    """
    from .reorder import LoggingDelivery
    session = Session(max_message=max_message)
    session.delivery = LoggingDelivery()
    session.feed(b"".join(encode(frame) for frame in canonical_frames))
    session.finish()
    return (tuple(session.delivery.pending()),
            tuple(session.delivery.published))


def per_channel_projection(messages) -> dict[int, list[tuple[int, int, bytes]]]:
    projection: dict[int, list[tuple[int, int, bytes]]] = {}
    for message in messages:
        projection.setdefault(message.channel, []).append(
            (message.epoch, message.index, message.payload))
    return projection


@dataclass
class CutEquivalence:
    scenario: Scenario
    reference: tuple
    cut_outputs: list[tuple]
    bytewise: tuple
    chunk_invariant: bool
    global_matches_reference: bool
    per_channel_matches: bool
    final_session: ReorderSession

    @property
    def all_matched(self) -> bool:
        return (self.chunk_invariant and self.per_channel_matches
                and self.global_matches_reference)

    def summary(self) -> dict:
        return {
            "name": self.scenario.name,
            "seed": self.scenario.seed,
            "wire_bytes": len(self.scenario.wire_bytes),
            "canonical_bytes": len(self.scenario.canonical_bytes),
            "byte_cuts": len(self.cut_outputs),
            "chunk_invariant": self.chunk_invariant,
            "global_matches_reference": self.global_matches_reference,
            "per_channel_matches": self.per_channel_matches,
            "all_matched": self.all_matched,
            "deliveries": [
                {"channel": m.channel, "epoch": m.epoch, "index": m.index,
                 "payload_hex": m.payload.hex()}
                for m in self.reference],
            "stats": self.final_session.stats.to_dict(),
        }


def check_cuts(scenario: Scenario, *, exhaustive: bool = True,
               max_message: int = 1 << 20) -> CutEquivalence:
    reference = reference_output(scenario.canonical, max_message)
    data = scenario.wire_bytes
    cut_outputs: list[tuple] = []
    cuts = range(len(data) + 1) if exhaustive else (
        {0, len(data), len(data) // 2, 1, len(data) - 1})
    last_session: ReorderSession | None = None
    for cut in cuts:
        session = ReorderSession(max_message, config=scenario.config)
        session.feed(data[:cut])
        session.feed(data[cut:])
        session.finish()
        cut_outputs.append(tuple(session.delivery.pending()))
        last_session = session

    byte_session = ReorderSession(max_message, config=scenario.config)
    for byte in data:
        byte_session.feed(bytes((byte,)))
    byte_session.finish()
    bytewise = tuple(byte_session.delivery.pending())
    last_session = byte_session

    baseline = cut_outputs[0]
    chunk_invariant = all(output == baseline for output in cut_outputs) \
        and bytewise == baseline
    global_matches = baseline == reference
    per_channel_matches = (
        per_channel_projection(baseline)
        == per_channel_projection(reference))
    return CutEquivalence(scenario=scenario, reference=reference,
                         cut_outputs=cut_outputs, bytewise=bytewise,
                         chunk_invariant=chunk_invariant,
                         global_matches_reference=global_matches,
                         per_channel_matches=per_channel_matches,
                         final_session=last_session)


def run_suite(*, seeds: range | int = range(1, 25),
              exhaustive: bool = True) -> list[CutEquivalence]:
    if isinstance(seeds, int):
        seeds = range(seeds, seeds + 1)
    results = []
    for seed in seeds:
        scenario = build_scenario(seed * 7919 + 13)
        results.append(check_cuts(scenario, exhaustive=exhaustive))
    return results


# ---------------------------------------------------------------------------
# Latency comparison against the in-order reference
# ---------------------------------------------------------------------------

@dataclass
class LatencyComparison:
    gap_fill_ms: list[float] = field(default_factory=list)
    reference_delivery_ms: list[float] = field(default_factory=list)
    reorder_total_median_ms: float = 0.0
    reference_total_median_ms: float = 0.0
    repetitions: int = 7
    chunk_size: int = 31

    def to_dict(self) -> dict:
        def stats(values):
            if not values:
                return {"count": 0, "median_ms": None, "p95_ms": None,
                        "mean_ms": None}
            ordered = sorted(values)
            p95 = ordered[min(len(ordered) - 1,
                              int(round(0.95 * (len(ordered) - 1))))]
            return {"count": len(values),
                    "median_ms": statistics.median(values),
                    "p95_ms": p95,
                    "mean_ms": statistics.mean(values)}

        gap = stats(self.gap_fill_ms)
        ref = stats(self.reference_delivery_ms)
        delta_median_ms = None
        if gap["median_ms"] is not None and ref["median_ms"] is not None:
            delta_median_ms = gap["median_ms"] - ref["median_ms"]
        return {
            "gap_fill_delivery": gap,
            "in_order_reference_delivery": ref,
            "median_latency_delta_ms": delta_median_ms,
            "reorder_total_median_ms": self.reorder_total_median_ms,
            "reference_total_median_ms": self.reference_total_median_ms,
            "total_processing_delta_ms":
                self.reorder_total_median_ms - self.reference_total_median_ms,
            "repetitions": self.repetitions,
            "chunk_size": self.chunk_size,
        }


def _chunked(data: bytes, size: int):
    for offset in range(0, len(data), size):
        yield data[offset:offset + size]


def compare_latency(scenario: Scenario, *, repetitions: int = 7,
                    chunk_size: int = 31) -> LatencyComparison:
    # Per-gap-fill release latency measured inside the reorder path.
    reorder = ReorderSession(config=scenario.config)
    for frame in scenario.wire:
        reorder.feed_frame(frame)
    reorder.finish()
    gap_records: list[GapFillRecord] = list(reorder.stats.gap_fills)

    # Per-message completion latency of the strict in-order reference, driven
    # one encoded frame at a time so the END-frame acceptance cost is paired.
    reference = Session()
    ref_delivery_ms: list[float] = []
    for frame in scenario.canonical:
        blob = encode(frame)
        before = {m.identity for m in reference.delivery.pending()}
        start = time.perf_counter()
        reference.feed(blob)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        after = reference.delivery.pending()
        if any(m.identity not in before for m in after):
            ref_delivery_ms.append(elapsed_ms)
    reference.finish()

    def median_total(data: bytes, factory) -> float:
        timings = []
        for _ in range(repetitions):
            session = factory()
            start = time.perf_counter()
            for chunk in _chunked(data, chunk_size):
                session.feed(chunk)
            session.finish()
            timings.append((time.perf_counter() - start) * 1000.0)
        return statistics.median(timings[1:]) if len(timings) > 1 else \
            statistics.median(timings)

    reorder_median = median_total(
        scenario.wire_bytes,
        lambda: ReorderSession(config=scenario.config))
    reference_median = median_total(
        scenario.canonical_bytes, Session)

    return LatencyComparison(
        gap_fill_ms=[record.release_ms for record in gap_records],
        reference_delivery_ms=ref_delivery_ms,
        reorder_total_median_ms=reorder_median,
        reference_total_median_ms=reference_median,
        repetitions=repetitions, chunk_size=chunk_size)


def overflow_probe(*, window_frames: int = 2) -> dict:
    """Stable failure for a frame beyond the sequence span, across byte cuts."""
    from .protocol_v2 import FrameV2 as V2Frame
    stream = b"".join(encode(frame) for frame in (
        V2Frame(1, 1, 0, OPEN),
        V2Frame(1, 1, 5, 0, b"far-ahead"),
    ))
    outcomes = []
    for cut in range(len(stream) + 1):
        session = ReorderSession(config=ReorderConfig(
            window_frames=window_frames, window_bytes=65536))
        try:
            session.feed(stream[:cut])
            session.feed(stream[cut:])
        except ReorderWindowExceeded as exc:
            outcomes.append((type(exc).__name__, exc.reason, exc.sequence))
        else:
            outcomes.append(("NO_ERROR", None, None))
    stable = len(set(outcomes)) == 1
    kind, reason, sequence = outcomes[0]
    return {"stable_across_cuts": stable, "exception": kind, "reason": reason,
            "sequence": sequence, "cuts": len(outcomes)}
