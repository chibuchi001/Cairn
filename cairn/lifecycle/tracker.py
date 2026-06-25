from __future__ import annotations
import asyncio
import json
import os
import time
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional
import httpx
from cairn.config import config
from cairn.lifecycle.classifier import FailureType
from cairn.utils.logger import logger

LOG_PATH = os.path.join("logs", "lifecycle.json")


@dataclass
class LifecycleEntry:
    bundle_id: str
    attempt: int
    submitted_at: float        # unix ms
    submitted_slot: int
    tip_lamports: int
    tip_percentile: int
    blockhash: str
    blockhash_slot: int
    status: str                # submitted | processed | confirmed | finalized | failed
    signatures: List[str] = field(default_factory=list)

    processed_at: Optional[float] = None
    processed_slot: Optional[int] = None
    confirmed_at: Optional[float] = None
    confirmed_slot: Optional[int] = None
    finalized_at: Optional[float] = None
    finalized_slot: Optional[int] = None

    failure_type: Optional[str] = None
    failure_reason: Optional[str] = None

    agent_reasoning: Optional[str] = None
    agent_decision: Optional[dict] = None

    # Derived latencies (ms)
    latency_to_processed: Optional[float] = None
    latency_processed_to_confirmed: Optional[float] = None
    latency_confirmed_to_finalized: Optional[float] = None

    retry_of: Optional[str] = None


class LifecycleTracker:
    """
    Tracks each bundle through Submitted → Processed → Confirmed → Finalized.

    Update sources:
      1. Direct RPC getSignatureStatuses polling (primary for devnet)
      2. Geyser stream events (when available)

    Persists every update to logs/lifecycle.json.
    """

    def __init__(self) -> None:
        self._entries: Dict[str, LifecycleEntry] = {}
        self._stopped = False
        os.makedirs("logs", exist_ok=True)
        self._load()

    def record(self, entry: LifecycleEntry) -> None:
        self._entries[entry.bundle_id] = entry
        self._persist()
        logger.info(
            f"[Lifecycle] Recorded {entry.bundle_id} | "
            f"slot={entry.submitted_slot} tip={entry.tip_lamports}"
        )

    def update(self, bundle_id: str, **kwargs) -> None:
        entry = self._entries.get(bundle_id)
        if entry is None:
            logger.warning(f"[Lifecycle] update() on unknown bundle: {bundle_id}")
            return
        for k, v in kwargs.items():
            if hasattr(entry, k):
                setattr(entry, k, v)
        # Derive latencies
        if entry.processed_at and entry.submitted_at:
            entry.latency_to_processed = entry.processed_at - entry.submitted_at
        if entry.confirmed_at and entry.processed_at:
            entry.latency_processed_to_confirmed = (
                entry.confirmed_at - entry.processed_at
            )
        if entry.finalized_at and entry.confirmed_at:
            entry.latency_confirmed_to_finalized = (
                entry.finalized_at - entry.confirmed_at
            )
        self._persist()
        logger.info(f"[Lifecycle] {bundle_id} → {entry.status}")

    def get(self, bundle_id: str) -> Optional[LifecycleEntry]:
        return self._entries.get(bundle_id)

    def get_all(self) -> List[LifecycleEntry]:
        return list(self._entries.values())

    def recent_success_rate(self, n: int = 10) -> float:
        recent = self.get_all()[-n:]
        if not recent:
            return 0.0
        ok = sum(
            1
            for e in recent
            if e.status in ("processed", "confirmed", "finalized")
        )
        return ok / len(recent)

    async def poll_pending(self) -> None:
        """
        Poll the RPC for signature statuses of bundles that haven't reached
        a terminal state.

        In simulation mode the signatures are synthetic (not on-chain), so
        we simulate realistic Processed → Confirmed → Finalized progression
        using wall-clock delays instead of querying the RPC.
        """
        pending = [
            e
            for e in self.get_all()
            if e.status in ("submitted", "pending", "processed", "confirmed")
            and e.status != "failed"
        ]
        if not pending:
            return

        if config.simulation_mode:
            now = time.time() * 1000
            for entry in pending:
                elapsed = now - entry.submitted_at
                # ~400 ms → processed, ~2000 ms → confirmed, ~32 s → finalized
                if elapsed >= 32_000 and entry.status != "finalized":
                    self.update(
                        entry.bundle_id,
                        status="finalized",
                        finalized_at=now,
                        finalized_slot=entry.submitted_slot + 80,
                        confirmed_at=entry.confirmed_at or (entry.submitted_at + 2000),
                        confirmed_slot=entry.confirmed_slot or (entry.submitted_slot + 5),
                        processed_at=entry.processed_at or (entry.submitted_at + 400),
                        processed_slot=entry.processed_slot or (entry.submitted_slot + 1),
                    )
                elif elapsed >= 2_000 and entry.status not in ("confirmed", "finalized"):
                    self.update(
                        entry.bundle_id,
                        status="confirmed",
                        confirmed_at=now,
                        confirmed_slot=entry.submitted_slot + 5,
                        processed_at=entry.processed_at or (entry.submitted_at + 400),
                        processed_slot=entry.processed_slot or (entry.submitted_slot + 1),
                    )
                elif elapsed >= 400 and entry.status == "submitted":
                    self.update(
                        entry.bundle_id,
                        status="processed",
                        processed_at=now,
                        processed_slot=entry.submitted_slot + 1,
                    )
            return

        # ── Real RPC polling path ─────────────────────────────────────────
        all_sigs = [sig for e in pending for sig in e.signatures]
        if not all_sigs:
            return

        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    config.rpc_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "getSignatureStatuses",
                        "params": [all_sigs, {"searchTransactionHistory": False}],
                    },
                )
                data = resp.json()
                statuses = (data.get("result") or {}).get("value") or []

                sig_idx = 0
                for entry in pending:
                    for sig in entry.signatures:
                        s = statuses[sig_idx] if sig_idx < len(statuses) else None
                        sig_idx += 1
                        if s is None:
                            continue
                        now = time.time() * 1000
                        slot = s.get("slot", 0)
                        err = s.get("err")
                        cstatus = s.get("confirmationStatus", "")

                        if err:
                            self.update(
                                entry.bundle_id,
                                status="failed",
                                failure_reason=json.dumps(err),
                            )
                            break
                        if cstatus == "finalized" and entry.status != "finalized":
                            self.update(
                                entry.bundle_id,
                                status="finalized",
                                finalized_at=now,
                                finalized_slot=slot,
                                confirmed_at=entry.confirmed_at or now,
                                confirmed_slot=entry.confirmed_slot or slot,
                                processed_at=entry.processed_at or now,
                                processed_slot=entry.processed_slot or slot,
                            )
                        elif (
                            cstatus == "confirmed"
                            and entry.status not in ("confirmed", "finalized")
                        ):
                            self.update(
                                entry.bundle_id,
                                status="confirmed",
                                confirmed_at=now,
                                confirmed_slot=slot,
                                processed_at=entry.processed_at or now,
                                processed_slot=entry.processed_slot or slot,
                            )
                        elif cstatus == "processed" and entry.status == "submitted":
                            self.update(
                                entry.bundle_id,
                                status="processed",
                                processed_at=now,
                                processed_slot=slot,
                            )
        except Exception as exc:
            logger.debug(f"[Lifecycle] Poll error: {exc}")

    # ── Persistence ───────────────────────────────────────────────────────

    def _persist(self) -> None:
        data = [asdict(e) for e in self._entries.values()]
        with open(LOG_PATH, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)

    def _load(self) -> None:
        if not os.path.exists(LOG_PATH):
            return
        try:
            with open(LOG_PATH, encoding="utf-8") as f:
                data = json.load(f)
            for d in data:
                entry = LifecycleEntry(**{
                    k: v for k, v in d.items() if k in LifecycleEntry.__dataclass_fields__
                })
                self._entries[entry.bundle_id] = entry
            logger.info(f"[Lifecycle] Loaded {len(self._entries)} existing entries")
        except Exception:
            logger.warning("[Lifecycle] Could not load existing log – starting fresh")
