"""Bounded out-of-order reassembly for versioned V2 frames.

The strict :class:`~adc012.session.Session` rejects a sequence gap as soon as
it meets a frame whose sequence is not exactly the next expected one, so a
single late fragment makes every later fragment unusable.  This module places
a small per-channel reorder window in front of that same strict state machine.

Guarantees
----------
* Frames inside the configured sequence span and byte capacity are buffered
  incrementally and released to the strict session in sequence order as holes
  close.  The released stream therefore goes through the identical assembly,
  delivery, cancellation, epoch and acknowledgement code as the in-order
  reference.
* Identical retransmissions (same channel/epoch/sequence and same frame
  content) are absorbed.  A conflicting retransmission raises
  :class:`ConflictingReplayError`.
* Frames from a superseded epoch are counted as late and dropped, matching the
  strict session's reference behaviour; they are never mixed into a new epoch.
* A frame whose sequence is farther ahead than ``window_frames`` or whose
  buffering would exceed ``window_bytes`` raises
  :class:`ReorderWindowExceeded` with stable structured fields.  The rejected
  frame is not buffered and the window keeps a consistent state.
* Cancels, epoch rollovers and explicit window closes purge every cached
  fragment, so old bytes can never reach the next message.
* Every decision is a pure function of the decoded frame order, so splitting
  the wire bytes into arbitrary chunks (including one byte per ``feed``)
  yields exactly the same deliveries and cancellation results.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from hashlib import sha256
from time import perf_counter_ns

from .delivery import DeliveredMessage, Delivery
from .protocol_v2 import CANCEL, OPEN, FrameV2, decode_one, encode
from .session import Session


class LoggingDelivery(Delivery):
    """Delivery registry that additionally retains every published message.

    The base registry drops messages once they are acknowledged or cancelled;
    the log preserves the full delivery sequence for order/latency checks.
    """

    def __init__(self):
        super().__init__()
        self.published: list[DeliveredMessage] = []

    def publish(self, message: DeliveredMessage) -> None:
        super().publish(message)
        self.published.append(message)


class ReorderError(ValueError):
    """Base class for deterministic reorder-window failures."""


class ReorderWindowExceeded(ReorderError):
    """A frame cannot be admitted inside the configured reorder window.

    ``reason`` is the stable failure kind: ``"sequence_span"`` when the
    sequence distance past the release cursor exceeds ``window_frames``, or
    ``"byte_capacity"`` when the cached payload would exceed ``window_bytes``.
    """

    def __init__(self, message: str, *, channel: int, epoch: int,
                 sequence: int, cursor: int, reason: str,
                 window_frames: int, window_bytes: int,
                 pending_bytes: int):
        super().__init__(message)
        self.channel = channel
        self.epoch = epoch
        self.sequence = sequence
        self.cursor = cursor
        self.reason = reason
        self.window_frames = window_frames
        self.window_bytes = window_bytes
        self.pending_bytes = pending_bytes

    def to_dict(self) -> dict:
        return {"error": type(self).__name__, "reason": self.reason,
                "channel": self.channel, "epoch": self.epoch,
                "sequence": self.sequence, "cursor": self.cursor,
                "window_frames": self.window_frames,
                "window_bytes": self.window_bytes,
                "pending_bytes": self.pending_bytes, "message": str(self)}


class ConflictingReplayError(ReorderError):
    """The same (channel, epoch, sequence) was re-sent with different content."""

    def __init__(self, *, channel: int, epoch: int, sequence: int):
        super().__init__(
            f"conflicting retransmission: channel={channel} epoch={epoch} "
            f"sequence={sequence}")
        self.channel = channel
        self.epoch = epoch
        self.sequence = sequence


class ReorderIncompleteError(ReorderError):
    """The stream ended while the reorder window still held unfilled gaps."""


@dataclass(frozen=True)
class ReorderConfig:
    """Capacity of one per-channel reorder window.

    ``window_frames`` is the maximum allowed distance
    ``sequence - release_cursor`` for a buffered frame; at most that many
    distinct ahead-of-cursor frames can be cached.  ``window_bytes`` is the
    maximum total payload bytes held in the cache at any instant.
    """

    window_frames: int = 8
    window_bytes: int = 65536

    def __post_init__(self):
        if not isinstance(self.window_frames, int) or self.window_frames < 1:
            raise ValueError("window_frames must be a positive integer")
        if not isinstance(self.window_bytes, int) or self.window_bytes < 1:
            raise ValueError("window_bytes must be a positive integer")

    def to_dict(self) -> dict:
        return {"window_frames": self.window_frames,
                "window_bytes": self.window_bytes}


def frame_digest(frame: FrameV2) -> str:
    """Content identity used for replay conflict checks.

    The scheme matches :meth:`Session._accept` for data frames and extends it
    uniformly to control frames (CANCEL has empty payload and its flags byte
    still participates).
    """
    return sha256(frame.payload + bytes((frame.flags,))).hexdigest()


@dataclass
class GapFillRecord:
    """Latency of the release chain triggered by closing a sequence hole."""

    channel: int
    epoch: int
    closing_sequence: int
    released_sequences: tuple[int, ...]
    cached_frames_released: int
    release_ns: int
    delivered_identities: tuple[tuple[int, int, int], ...] = ()

    @property
    def release_ms(self) -> float:
        return self.release_ns / 1_000_000.0

    def to_dict(self) -> dict:
        return {"channel": self.channel, "epoch": self.epoch,
                "closing_sequence": self.closing_sequence,
                "released_sequences": list(self.released_sequences),
                "cached_frames_released": self.cached_frames_released,
                "release_ns": self.release_ns,
                "release_ms": self.release_ms,
                "delivered_identities": [list(i) for i in self.delivered_identities]}


@dataclass
class ReorderStats:
    """Observable counters and per-gap-fill timing records."""

    frames_decoded: int = 0
    frames_released: int = 0
    frames_buffered: int = 0
    identical_retransmits: int = 0
    late_epoch_frames: int = 0
    discarded_after_cancel_frames: int = 0
    discarded_after_cancel_bytes: int = 0
    discarded_on_epoch_frames: int = 0
    discarded_on_epoch_bytes: int = 0
    discarded_on_close_frames: int = 0
    discarded_on_close_bytes: int = 0
    overflow_events: int = 0
    conflict_events: int = 0
    peak_pending_frames: int = 0
    peak_pending_bytes: int = 0
    peak_total_pending_frames: int = 0
    peak_total_pending_bytes: int = 0
    gap_fills: list[GapFillRecord] = field(default_factory=list)
    late_epoch_events: list[dict] = field(default_factory=list)

    def record_peak(self, windows: dict[int, "ReorderWindow"]) -> None:
        """Sample at-rest cache occupancy (after the release pump drained)."""
        frames = sum(len(w.buffer) for w in windows.values())
        bytes_ = sum(w.pending_bytes for w in windows.values())
        self.peak_total_pending_frames = max(self.peak_total_pending_frames,
                                             frames)
        self.peak_total_pending_bytes = max(self.peak_total_pending_bytes,
                                            bytes_)
        self.peak_pending_frames = max(
            self.peak_pending_frames,
            max((len(w.buffer) for w in windows.values()), default=0))
        self.peak_pending_bytes = max(
            self.peak_pending_bytes,
            max((w.pending_bytes for w in windows.values()), default=0))

    def to_dict(self) -> dict:
        return {
            "frames_decoded": self.frames_decoded,
            "frames_released": self.frames_released,
            "frames_buffered": self.frames_buffered,
            "identical_retransmits": self.identical_retransmits,
            "late_epoch_frames": self.late_epoch_frames,
            "discarded_after_cancel_frames": self.discarded_after_cancel_frames,
            "discarded_after_cancel_bytes": self.discarded_after_cancel_bytes,
            "discarded_on_epoch_frames": self.discarded_on_epoch_frames,
            "discarded_on_epoch_bytes": self.discarded_on_epoch_bytes,
            "discarded_on_close_frames": self.discarded_on_close_frames,
            "discarded_on_close_bytes": self.discarded_on_close_bytes,
            "overflow_events": self.overflow_events,
            "conflict_events": self.conflict_events,
            "peak_pending_frames": self.peak_pending_frames,
            "peak_pending_bytes": self.peak_pending_bytes,
            "peak_total_pending_frames": self.peak_total_pending_frames,
            "peak_total_pending_bytes": self.peak_total_pending_bytes,
            "gap_fill_count": len(self.gap_fills),
            "gap_fills": [record.to_dict() for record in self.gap_fills],
            "late_epoch_events": list(self.late_epoch_events[-32:]),
        }


class ReorderWindow:
    """Per-channel, per-epoch bounded reorder cache."""

    ACTIVE = "active"
    CLOSED = "closed"

    def __init__(self, channel: int, epoch: int, config: ReorderConfig,
                 stats: ReorderStats):
        self.channel = channel
        self.epoch = epoch
        self.config = config
        self.stats = stats
        self.cursor = 0
        self.buffer: dict[int, FrameV2] = {}
        #: Digest of every sequence ever admitted (buffered or released).
        self.known: dict[int, str] = {}
        self.pending_bytes = 0
        self.state = self.ACTIVE

    # -- inspection -------------------------------------------------------
    @property
    def pending_frames(self) -> int:
        return len(self.buffer)

    def pending_payload(self) -> int:
        return self.pending_bytes

    # -- admission --------------------------------------------------------
    def offer(self, frame: FrameV2) -> list[FrameV2]:
        """Admit one same-epoch sequenced frame; return newly ordered frames."""
        digest = frame_digest(frame)
        previous = self.known.get(frame.sequence)
        if previous is not None:
            if previous != digest:
                self.stats.conflict_events += 1
                raise ConflictingReplayError(channel=self.channel,
                                             epoch=self.epoch,
                                             sequence=frame.sequence)
            self.stats.identical_retransmits += 1
            return []

        if self.state == self.CLOSED:
            # Explicitly closed window: bypass reordering and let the strict
            # session enforce order.  No frame is cached here.
            self.known[frame.sequence] = digest
            return [frame]

        distance = frame.sequence - self.cursor
        if distance > self.config.window_frames:
            self.stats.overflow_events += 1
            raise ReorderWindowExceeded(
                f"channel {self.channel} epoch {self.epoch} sequence "
                f"{frame.sequence} is {distance} ahead of cursor "
                f"{self.cursor} > window_frames {self.config.window_frames}",
                channel=self.channel, epoch=self.epoch,
                sequence=frame.sequence, cursor=self.cursor,
                reason="sequence_span",
                window_frames=self.config.window_frames,
                window_bytes=self.config.window_bytes,
                pending_bytes=self.pending_bytes)

        # A frame at the cursor is released by the pump in this same call and
        # never occupies the cache; capacity bounds only retained fragments.
        if distance > 0 and \
                self.pending_bytes + len(frame.payload) > self.config.window_bytes:
            self.stats.overflow_events += 1
            raise ReorderWindowExceeded(
                f"channel {self.channel} epoch {self.epoch}: buffering "
                f"sequence {frame.sequence} would use "
                f"{self.pending_bytes + len(frame.payload)} bytes > "
                f"window_bytes {self.config.window_bytes}",
                channel=self.channel, epoch=self.epoch,
                sequence=frame.sequence, cursor=self.cursor,
                reason="byte_capacity",
                window_frames=self.config.window_frames,
                window_bytes=self.config.window_bytes,
                pending_bytes=self.pending_bytes)

        self.buffer[frame.sequence] = frame
        self.known[frame.sequence] = digest
        self.pending_bytes += len(frame.payload)
        if distance > 0:
            self.stats.frames_buffered += 1
        return self.pump()

    def pump(self) -> list[FrameV2]:
        """Release the maximal contiguous prefix starting at ``cursor``."""
        released: list[FrameV2] = []
        while self.cursor in self.buffer:
            frame = self.buffer.pop(self.cursor)
            self.pending_bytes -= len(frame.payload)
            released.append(frame)
            self.cursor += 1
            self.stats.frames_released += 1
            # A CANCEL closes the epoch's sequenced space; do not chain past
            # it in this release batch.  The session purges the leftovers.
            if frame.flags == CANCEL:
                break
        return released

    # -- teardown ---------------------------------------------------------
    def purge(self, reason: str) -> tuple[int, int]:
        """Drop every cached fragment; return (frames, payload bytes)."""
        frames = len(self.buffer)
        bytes_ = self.pending_bytes
        self.buffer.clear()
        self.pending_bytes = 0
        if reason == "cancel":
            self.stats.discarded_after_cancel_frames += frames
            self.stats.discarded_after_cancel_bytes += bytes_
        elif reason == "epoch":
            self.stats.discarded_on_epoch_frames += frames
            self.stats.discarded_on_epoch_bytes += bytes_
        elif reason == "close":
            self.stats.discarded_on_close_frames += frames
            self.stats.discarded_on_close_bytes += bytes_
        return frames, bytes_

    def close(self) -> tuple[int, int]:
        discarded = self.purge("close")
        self.state = self.CLOSED
        return discarded


class ReorderSession:
    """Byte-stream session that reorders per-channel V2 frames in a window.

    The public surface mirrors :class:`~adc012.session.Session`: ``feed``
    accepts arbitrary byte chunks and returns the current
    :class:`~adc012.delivery.Delivery` pending tuple; ``delivery`` exposes the
    same pending/acknowledge registry; ``finish`` validates a complete stream;
    ``export_state``/``restore`` checkpoint parser and window state.
    """

    def __init__(self, max_message: int = 1 << 20, *,
                 window_frames: int = 8, window_bytes: int = 65536,
                 window: "int | ReorderConfig | None" = None,
                 window_capacity: int | None = None,
                 capacity: int | None = None,
                 config: ReorderConfig | None = None):
        if isinstance(window, ReorderConfig):
            if config is None:
                config = window
            window = None
        frame_span = window if isinstance(window, int) else window_frames
        byte_capacity = window_capacity if window_capacity is not None \
            else (capacity if capacity is not None else window_bytes)
        self.max_message = max_message
        self.config = config if config is not None else ReorderConfig(
            window_frames=frame_span, window_bytes=byte_capacity)
        if self.config.window_bytes > max_message:
            # The reorder cache never needs to exceed the per-message limit;
            # keep the two configured capacities coherent.
            self.config = ReorderConfig(self.config.window_frames, max_message)
        self._wire = bytearray()
        self.inner = Session(max_message=max_message)
        self.inner.delivery = LoggingDelivery()
        self._windows: dict[int, ReorderWindow] = {}
        self.stats = ReorderStats()

    # -- compatibility with Session --------------------------------------
    @property
    def delivery(self):
        return self.inner.delivery

    @property
    def delivery_log(self) -> tuple[DeliveredMessage, ...]:
        """Every message published so far, in publish order (incl. cancelled)."""
        return tuple(getattr(self.inner.delivery, "published", ()))

    def feed(self, chunk: bytes) -> tuple[DeliveredMessage, ...]:
        self._wire.extend(chunk)
        while True:
            frame = decode_one(self._wire)
            if frame is None:
                break
            self.stats.frames_decoded += 1
            self._handle(frame)
            self.stats.record_peak(self._windows)
        return self.inner.delivery.pending()

    def feed_frame(self, frame: FrameV2) -> tuple[DeliveredMessage, ...]:
        """Process one already-decoded frame (used by metrics drivers)."""
        self.stats.frames_decoded += 1
        self._handle(frame)
        self.stats.record_peak(self._windows)
        return self.inner.delivery.pending()

    def finish(self) -> None:
        if self._wire:
            raise ValueError("incomplete v2 frame: truncated header or payload")
        self.inner.finish()
        gaps = {ch: w for ch, w in self._windows.items() if w.buffer}
        if gaps:
            detail = ", ".join(
                f"channel {ch} epoch {w.epoch} has {w.pending_frames} cached "
                f"frame(s) behind cursor {w.cursor}"
                for ch, w in sorted(gaps.items()))
            raise ReorderIncompleteError(f"unfilled reorder gap: {detail}")

    # -- window lifecycle -------------------------------------------------
    def window(self, channel: int) -> ReorderWindow | None:
        return self._windows.get(channel)

    def pending_bytes(self, channel: int) -> int:
        window = self._windows.get(channel)
        return window.pending_payload() if window else 0

    def close_window(self, channel: int) -> tuple[int, int]:
        """Close one channel's reorder window and drop its cached fragments."""
        window = self._windows.get(channel)
        if window is None:
            return 0, 0
        return window.close()

    def close_all_windows(self) -> dict[int, tuple[int, int]]:
        return {ch: w.close() for ch, w in self._windows.items()}

    def close(self) -> dict[int, tuple[int, int]]:
        """Close every per-channel reorder window and purge its cache."""
        return self.close_all_windows()

    def report(self) -> dict:
        return {"max_message": self.max_message,
                "config": self.config.to_dict(),
                "stats": self.stats.to_dict(),
                "windows": {str(ch): {
                    "epoch": w.epoch, "cursor": w.cursor, "state": w.state,
                    "pending_frames": w.pending_frames,
                    "pending_bytes": w.pending_payload()}
                    for ch, w in sorted(self._windows.items())}}

    # -- frame routing ----------------------------------------------------
    def _handle(self, frame: FrameV2) -> None:
        if frame.flags == OPEN:
            # Strict validation (sequence 0, epoch advance) and channel reset
            # happen in the reference session first.
            self.inner._accept(frame)
            old = self._windows.pop(frame.channel, None)
            if old is not None:
                old.purge("epoch")
            self._windows[frame.channel] = ReorderWindow(
                frame.channel, frame.epoch, self.config, self.stats)
            return

        window = self._windows.get(frame.channel)
        if window is None:
            # No OPEN observed for this channel: delegate so the strict session
            # raises its stable "channel epoch not open" failure.
            self.inner._accept(frame)
            return

        if frame.epoch < window.epoch:
            # Late frame from a replaced generation: check and drop, exactly as
            # the strict Session does after an epoch advance.
            self.stats.late_epoch_frames += 1
            self.stats.late_epoch_events.append(
                {"channel": frame.channel, "epoch": frame.epoch,
                 "sequence": frame.sequence, "flags": frame.flags})
            return
        if frame.epoch > window.epoch:
            # A future generation without its OPEN is invalid; let the strict
            # state machine emit the canonical error.
            self.inner._accept(frame)
            return

        started = perf_counter_ns()
        released = window.offer(frame)
        if not released:
            return
        before = {message.identity for message in self.inner.delivery.pending()}
        delivered: list[DeliveredMessage] = []
        for ordered in released:
            self.inner._accept(ordered)
            for message in self.inner.delivery.pending():
                if (message.identity not in before
                        and message not in delivered):
                    delivered.append(message)
        release_ns = perf_counter_ns() - started

        if any(ordered.flags == CANCEL for ordered in released):
            # The cancel has now been applied by the strict session (which
            # clears the partial message and cancels pending deliveries for
            # the epoch).  Anything still cached for this epoch is stale and
            # must never reach a later message.
            window.purge("cancel")

        if len(released) > 1:
            self.stats.gap_fills.append(GapFillRecord(
                channel=frame.channel, epoch=window.epoch,
                closing_sequence=released[0].sequence,
                released_sequences=tuple(item.sequence for item in released),
                cached_frames_released=len(released) - 1,
                release_ns=release_ns,
                delivered_identities=tuple(message.identity
                                           for message in delivered)))

    # -- checkpointing ----------------------------------------------------
    def export_state(self) -> str:
        state = {"kind": "adc012.reorder.ReorderSession", "version": 2,
                 "max_message": self.max_message,
                 "config": self.config.to_dict(),
                 "wire_hex": self._wire.hex(),
                 "session": json.loads(self.inner.export_state()),
                 "windows": {str(ch): {
                     "epoch": w.epoch, "cursor": w.cursor, "state": w.state,
                     "pending_bytes": w.pending_bytes,
                     "buffer": {str(seq): encode(item).hex()
                                for seq, item in sorted(w.buffer.items())},
                     "known": {str(seq): digest
                               for seq, digest in sorted(w.known.items())}}
                     for ch, w in sorted(self._windows.items())}}
        return json.dumps(state, sort_keys=True, separators=(",", ":"))

    @classmethod
    def restore(cls, body: str) -> "ReorderSession":
        state = json.loads(body)
        if state.get("kind") != "adc012.reorder.ReorderSession" \
                or state.get("version") != 2:
            raise ValueError("unsupported reorder session state")
        config_raw = state["config"]
        config = ReorderConfig(config_raw["window_frames"],
                               config_raw["window_bytes"])
        session = cls(state["max_message"], config=config)
        session._wire = bytearray.fromhex(state["wire_hex"])
        session.inner = Session.restore(json.dumps(state["session"]))
        for channel_raw, raw in state["windows"].items():
            window = ReorderWindow(int(channel_raw), raw["epoch"], config,
                                   session.stats)
            window.cursor = raw["cursor"]
            window.state = raw["state"]
            window.pending_bytes = raw["pending_bytes"]
            for sequence_raw, frame_hex in raw["buffer"].items():
                frame = decode_one(bytearray.fromhex(frame_hex))
                if frame is None:
                    raise ValueError("invalid buffered frame in saved state")
                window.buffer[int(sequence_raw)] = frame
            window.known = {int(seq): digest
                            for seq, digest in raw["known"].items()}
            session._windows[int(channel_raw)] = window
        session.stats.record_peak(session._windows)
        return session


# Descriptive aliases for callers that think of the component as a parser,
# buffer or reordering session under a different conventional name.
ReorderParser = ReorderSession
ReorderingSession = ReorderSession
ReorderBuffer = ReorderWindow
WindowConfig = ReorderConfig


def parse_reordered(data: bytes, config: ReorderConfig | None = None,
                    max_message: int = 1 << 20
                    ) -> tuple[DeliveredMessage, ...]:
    """Feed a complete reordered byte stream and return its deliveries."""
    session = ReorderSession(max_message, config=config)
    session.feed(data)
    session.finish()
    return session.delivery.pending()
