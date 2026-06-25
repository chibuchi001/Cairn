from __future__ import annotations
import asyncio
import json
import time
from dataclasses import dataclass
from typing import Optional
import websockets
import websockets.exceptions
import httpx
from cairn.config import config, JITO_MIN_TIP_LAMPORTS
from cairn.utils.logger import logger

STALE_THRESHOLD_S = 15.0


@dataclass
class TipSnapshot:
    p25: int
    p50: int
    p75: int
    p95: int
    p99: int
    ema50: int
    sampled_at: float  # monotonic seconds


class TipOracle:
    """
    Keeps a live view of the Jito tip market.

    Primary:  Jito tip-stream WebSocket
    Fallback: tip_floor REST endpoint polled every 5 s

    The WS feed publishes roughly every 1 s.  During low-activity windows it
    can go quiet for 30+ s – this is not a connection issue, just low MEV
    activity.  The REST fallback covers those gaps.

    All values are returned in lamports with the 1000-lamport Jito minimum
    floor enforced.
    """

    def __init__(self) -> None:
        self._latest: Optional[TipSnapshot] = None
        self._stopped: bool = False
        self._poll_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        # Seed immediately via REST so we have data before first bundle
        await self._poll_rest()
        # Start WS stream + REST poll in background
        asyncio.create_task(self._run_ws())
        self._poll_task = asyncio.create_task(self._run_rest_poll())
        logger.info("[TipOracle] Started")

    async def stop(self) -> None:
        self._stopped = True
        if self._poll_task:
            self._poll_task.cancel()

    def get_tip(self, percentile: int) -> int:
        """
        Return tip in lamports at the requested percentile (50/75/95).
        Jito minimum floor is always enforced.
        """
        if self._latest is None:
            # Conservative fallback while feed is warming up
            fallbacks = {50: 1_000, 75: 5_000, 90: 10_000, 95: 50_000}
            return max(JITO_MIN_TIP_LAMPORTS, fallbacks.get(percentile, 1_000))
        snap = self._latest
        raw = {50: snap.p50, 75: snap.p75, 90: snap.p95, 95: snap.p99}.get(
            percentile, snap.p50
        )
        return max(JITO_MIN_TIP_LAMPORTS, raw)

    def get_snapshot(self) -> Optional[TipSnapshot]:
        return self._latest

    def is_stale(self) -> bool:
        if self._latest is None:
            return True
        return (time.monotonic() - self._latest.sampled_at) > STALE_THRESHOLD_S

    # ── WebSocket feed ────────────────────────────────────────────────────

    async def _run_ws(self) -> None:
        retry_delay = 1.0
        while not self._stopped:
            try:
                async with websockets.connect(
                    config.jito_tip_stream_url,
                    ping_interval=20,
                    close_timeout=5,
                ) as ws:
                    retry_delay = 1.0
                    logger.info("[TipOracle] WebSocket connected to Jito tip stream")
                    async for raw in ws:
                        if self._stopped:
                            break
                        try:
                            msgs = json.loads(raw)
                            if isinstance(msgs, list) and msgs:
                                self._apply(msgs[0])
                        except (json.JSONDecodeError, KeyError):
                            pass
            except Exception as exc:
                logger.debug(f"[TipOracle] WS error: {exc}")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30.0)

    async def _run_rest_poll(self) -> None:
        while not self._stopped:
            await asyncio.sleep(5.0)
            if self.is_stale():
                await self._poll_rest()

    async def _poll_rest(self) -> None:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(
                    "https://bundles.jito.wtf/api/v1/bundles/tip_floor"
                )
                data = resp.json()
                if isinstance(data, list) and data:
                    self._apply(data[0])
                    logger.debug("[TipOracle] Updated via REST fallback")
        except Exception:
            pass

    def _apply(self, msg: dict) -> None:
        def to_lam(sol: float) -> int:
            if not sol or sol != sol:  # NaN guard
                return JITO_MIN_TIP_LAMPORTS
            return max(JITO_MIN_TIP_LAMPORTS, int(sol * 1_000_000_000))

        self._latest = TipSnapshot(
            p25=to_lam(msg.get("landed_tips_25th_percentile", 0)),
            p50=to_lam(msg.get("landed_tips_50th_percentile", 0)),
            p75=to_lam(msg.get("landed_tips_75th_percentile", 0)),
            p95=to_lam(msg.get("landed_tips_95th_percentile", 0)),
            p99=to_lam(msg.get("landed_tips_99th_percentile", 0)),
            ema50=to_lam(msg.get("ema_landed_tips_50th_percentile", 0)),
            sampled_at=time.monotonic(),
        )
        logger.debug(
            f"[TipOracle] p50={self._latest.p50} p75={self._latest.p75} p95={self._latest.p95}"
        )
