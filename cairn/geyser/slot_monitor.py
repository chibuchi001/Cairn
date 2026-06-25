from __future__ import annotations
import asyncio
import time
from collections import deque
from typing import Literal
from cairn.geyser.client import GeyserClient
from cairn.utils.logger import logger

HealthGrade = Literal["A", "B", "C", "D", "F"]


class SlotMonitor:
    """
    Tracks the live slot head and computes network health metrics.

    Reads state directly from GeyserClient (which updates it from the WS
    stream) and maintains:
      - processed→confirmed latency ring buffer
      - skip detection (slot gaps)
      - health grade (A–F)

    Skip detection works by recording the wall-clock time when we first see
    each processed slot. Gaps in the sequence (slot N+2 without N+1) mean
    one or more leaders skipped their windows.
    """

    def __init__(self, geyser: GeyserClient) -> None:
        self._g = geyser
        self._last_processed: int = 0
        self._skipped_count: int = 0

        # slot → wall-clock ms when first processed
        self._proc_times: dict[int, float] = {}
        # ring buffer of processed→confirmed latency (ms)
        self._latency_buf: deque[float] = deque(maxlen=100)

        self._last_confirmed: int = 0
        self._stopped: bool = False

    async def start(self) -> None:
        asyncio.create_task(self._monitor_loop())
        logger.info("[SlotMonitor] Started")

    def stop(self) -> None:
        self._stopped = True

    # ── Properties ────────────────────────────────────────────────────────

    @property
    def current_slot(self) -> int:
        return self._g.current_slot

    @property
    def confirmed_slot(self) -> int:
        return self._g.confirmed_slot

    @property
    def finalized_slot(self) -> int:
        return self._g.finalized_slot

    @property
    def skipped_slot_count(self) -> int:
        return self._skipped_count

    # ── Metrics ───────────────────────────────────────────────────────────

    def avg_processed_to_confirmed_ms(self, n: int = 20) -> float:
        """
        Rolling average of processed→confirmed latency.

        The single most useful network health signal. Under normal mainnet
        conditions this sits around 1.9–2.1 s. Spikes above 5 s indicate
        validator lag or heavy congestion.
        """
        if not self._latency_buf:
            return 2_000.0
        samples = list(self._latency_buf)[-n:]
        return sum(samples) / len(samples)

    def network_health_grade(self) -> HealthGrade:
        ms = self.avg_processed_to_confirmed_ms()
        if ms < 1_400:
            return "A"
        if ms < 2_200:
            return "B"
        if ms < 3_500:
            return "C"
        if ms < 5_000:
            return "D"
        return "F"

    # ── Background loop ───────────────────────────────────────────────────

    async def _monitor_loop(self) -> None:
        while not self._stopped:
            await asyncio.sleep(0.4)  # ~1 slot
            now_ms = time.monotonic() * 1000
            slot = self._g.current_slot
            confirmed = self._g.confirmed_slot

            if slot > 0 and slot != self._last_processed:
                # Skip detection
                if self._last_processed > 0 and slot - self._last_processed > 1:
                    skipped = slot - self._last_processed - 1
                    self._skipped_count += skipped
                    logger.warning(
                        f"[SlotMonitor] Skip: slots "
                        f"{self._last_processed + 1}–{slot - 1} ({skipped} slot{'s' if skipped > 1 else ''})"
                    )
                self._proc_times[slot] = now_ms
                self._last_processed = slot

                # Prune old entries
                if len(self._proc_times) > 300:
                    oldest = min(self._proc_times)
                    del self._proc_times[oldest]

            # Record latency when confirmed advances
            if confirmed > self._last_confirmed:
                proc_ms = self._proc_times.get(confirmed)
                if proc_ms is not None:
                    latency = now_ms - proc_ms
                    if 200 < latency < 15_000:  # sanity bounds
                        self._latency_buf.append(latency)
                self._last_confirmed = confirmed
