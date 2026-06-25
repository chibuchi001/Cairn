"""
Cairn – Main Orchestrator

Runs the full demo:
  1. Warmup: wait for a live slot before submitting anything
  2. For each bundle (default 12):
       a. Get current slot + network health
       b. Get live tip percentile
       c. Fetch blockhash at "confirmed" (always fresh)
       d. Build memo transaction
       e. Submit bundle (Jito on mainnet, RPC on devnet)
       f. Record lifecycle entry
       g. On failure → AIAgent.decide() → apply decision → retry
  3. Poll pending entries to finalized
  4. Print summary

Run:
    python -m cairn.main
    FAULT_INJECTION=true python -m cairn.main
"""
from __future__ import annotations
import asyncio
import os
import sys
import time
from dataclasses import asdict
from typing import Optional
import base58
from solders.keypair import Keypair

from cairn.config import config
from cairn.utils.logger import logger
from cairn.geyser.client import GeyserClient
from cairn.geyser.slot_monitor import SlotMonitor
from cairn.jito.tip_oracle import TipOracle
from cairn.jito.bundle_submitter import BundleSubmitter
from cairn.lifecycle.tracker import LifecycleTracker, LifecycleEntry
from cairn.lifecycle.classifier import classify_failure
from cairn.agent.agent import AIAgent, AgentContext
from cairn.transaction.builder import TransactionBuilder, BlockhashInfo

MAX_RETRY = 4
POLL_INTERVAL_S = 3.0
BUNDLE_GAP_S = 8.0
WARMUP_TIMEOUT_S = 12.0


async def main() -> None:
    logger.info("═" * 56)
    logger.info("  Cairn – Solana smart transaction stack")
    logger.info(f"  network         : {config.network}")
    logger.info(f"  simulation_mode : {config.simulation_mode}")
    logger.info(f"  bundle_count    : {config.bundle_count}")
    logger.info(
        f"  fault_injection : {config.fault_injection} "
        f"(index {config.fault_injection_index})"
    )
    logger.info("═" * 56)

    # ── Validate wallet ───────────────────────────────────────────────────
    if not config.private_key:
        logger.error("PRIVATE_KEY not set in .env")
        sys.exit(1)
    try:
        payer = Keypair.from_base58_string(config.private_key)
    except Exception:
        logger.error("PRIVATE_KEY is not a valid base58-encoded keypair")
        sys.exit(1)
    logger.info(f"  payer           : {payer.pubkey()}")

    # ── Check balance ─────────────────────────────────────────────────────
    import httpx
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            config.rpc_url,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getBalance",
                "params": [str(payer.pubkey()), {"commitment": "confirmed"}],
            },
        )
        balance = r.json()["result"]["value"]
    logger.info(f"  balance         : {balance / 1e9:.5f} SOL")
    if balance < 500_000 and not config.simulation_mode:
        logger.error("Balance too low – need ≥ 0.0005 SOL (fees + tips)")
        sys.exit(1)
    elif balance < 500_000:
        logger.info("  (simulation mode – balance check skipped)")

    # ── Build components ──────────────────────────────────────────────────
    geyser = GeyserClient()
    geyser.watch_account(str(payer.pubkey()))
    slot_monitor = SlotMonitor(geyser)
    tip_oracle = TipOracle()
    builder = TransactionBuilder(config.rpc_url)
    submitter = BundleSubmitter()
    tracker = LifecycleTracker()
    agent = AIAgent()

    # ── Start background tasks ────────────────────────────────────────────
    bg = [
        asyncio.create_task(geyser.start()),
        asyncio.create_task(tip_oracle.start()),
    ]
    await slot_monitor.start()

    # ── Warmup: wait for a live slot ──────────────────────────────────────
    logger.info("[Main] Waiting for live slot signal...")
    elapsed = 0.0
    while geyser.current_slot == 0 and elapsed < WARMUP_TIMEOUT_S:
        await asyncio.sleep(0.3)
        elapsed += 0.3
    if geyser.current_slot == 0:
        logger.warning("[Main] No stream slot yet – RPC poll will seed it shortly")

    if tip_oracle.is_stale():
        logger.warning("[Main] Tip data is stale – using conservative fallback")

    snap = tip_oracle.get_snapshot()
    grade = slot_monitor.network_health_grade()
    delta = slot_monitor.avg_processed_to_confirmed_ms()
    logger.info("─" * 56)
    logger.info(f"[Main]  current_slot       : {slot_monitor.current_slot}")
    logger.info(f"[Main]  network_grade      : {grade}  (P→C {delta:.0f} ms)")
    logger.info(
        f"[Main]  tip p50/p75/p95    : "
        f"{snap.p50 if snap else '?'} / "
        f"{snap.p75 if snap else '?'} / "
        f"{snap.p95 if snap else '?'} lam"
    )
    logger.info("─" * 56)
    logger.info(f"[Main] Submitting {config.bundle_count} bundles...\n")

    # ── Bundle demo loop ──────────────────────────────────────────────────
    for i in range(config.bundle_count):
        logger.info(f"\n─── Bundle {i + 1} / {config.bundle_count} ─────────────────────")
        is_fault = config.fault_injection and i == config.fault_injection_index
        await submit_with_retry(
            bundle_idx=i,
            is_fault=is_fault,
            payer=payer,
            builder=builder,
            submitter=submitter,
            tracker=tracker,
            slot_monitor=slot_monitor,
            tip_oracle=tip_oracle,
            agent=agent,
        )
        if i < config.bundle_count - 1:
            await asyncio.sleep(BUNDLE_GAP_S)

    # ── Wait for everything to finalize ───────────────────────────────────
    logger.info("\n[Main] Polling pending entries to finalized...")
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline:
        await tracker.poll_pending()
        still = [
            e
            for e in tracker.get_all()
            if e.status in ("submitted", "processed", "pending")
        ]
        if not still:
            break
        logger.info(f"[Main] {len(still)} entries still pending...")
        await asyncio.sleep(POLL_INTERVAL_S)

    _print_summary(tracker, slot_monitor)

    for task in bg:
        task.cancel()
    await asyncio.gather(*bg, return_exceptions=True)
    logger.info("[Main] Done. Lifecycle log: logs/lifecycle.json")


# ── Bundle submission ─────────────────────────────────────────────────────────


async def submit_with_retry(
    *,
    bundle_idx: int,
    is_fault: bool,
    payer: Keypair,
    builder: TransactionBuilder,
    submitter: BundleSubmitter,
    tracker: LifecycleTracker,
    slot_monitor: SlotMonitor,
    tip_oracle: TipOracle,
    agent: AIAgent,
) -> None:
    tip_percentile: int = 50
    attempt = 0
    bh: Optional[BlockhashInfo] = None
    retry_of: Optional[str] = None

    while attempt < MAX_RETRY:
        attempt += 1
        current_slot = slot_monitor.current_slot

        # ── Fetch blockhash ───────────────────────────────────────────────
        if bh is None or attempt > 1:
            if is_fault and attempt == 1:
                bh = await builder.get_aged_blockhash(current_slot)
            else:
                bh = await builder.get_blockhash(current_slot)

        bh_age = builder.blockhash_age(bh, current_slot)
        tip_lam = tip_oracle.get_tip(tip_percentile)
        snap = tip_oracle.get_snapshot()

        # ── Build tx ──────────────────────────────────────────────────────
        msg = f"cairn bundle={bundle_idx + 1} attempt={attempt} ts={int(time.time())}"
        tx = await builder.build_memo_transaction(payer, msg, bh)

        # ── Submit ────────────────────────────────────────────────────────
        result = await submitter.submit(
            transactions=[tx],
            tip_lamports=tip_lam,
            tip_percentile=tip_percentile,
            payer=payer,
            blockhash=bh.blockhash,
            blockhash_age=bh_age,
        )
        result.submitted_slot = current_slot

        # ── Record ────────────────────────────────────────────────────────
        ftype, freason = (
            classify_failure(result.jito_error) if result.jito_error else (None, None)
        )
        entry = LifecycleEntry(
            bundle_id=result.bundle_id,
            attempt=attempt,
            submitted_at=result.submitted_at,
            submitted_slot=current_slot,
            tip_lamports=tip_lam,
            tip_percentile=tip_percentile,
            blockhash=bh.blockhash,
            blockhash_slot=bh.fetched_at_slot,
            status=result.status,
            signatures=result.signatures,
            retry_of=retry_of,
            failure_type=ftype,
            failure_reason=freason,
        )
        tracker.record(entry)

        # ── Handle failure ────────────────────────────────────────────────
        if result.status == "failed":
            ftype2, freason2 = classify_failure(result.jito_error or "unknown")
            logger.warning(
                f"[Main] Bundle {result.bundle_id} FAILED "
                f"(attempt {attempt}): {ftype2}"
            )

            if attempt >= MAX_RETRY:
                logger.error(f"[Main] Max retries reached – aborting")
                break

            ctx = AgentContext(
                bundle_id=result.bundle_id,
                attempt=attempt,
                failure_type=ftype2,
                failure_reason=freason2,
                current_slot=current_slot,
                blockhash_age=bh_age,
                blockhash_max_age=150,
                blockhash_expired=ftype2 == "blockhash_expired" or bh_age >= 150,
                current_tip_lamports=tip_lam,
                current_tip_percentile=tip_percentile,
                tip_p50=snap.p50 if snap else tip_lam,
                tip_p75=snap.p75 if snap else tip_lam,
                tip_p95=snap.p95 if snap else tip_lam,
                processed_to_confirmed_delta_ms=slot_monitor.avg_processed_to_confirmed_ms(),
                recent_bundle_success_rate=tracker.recent_success_rate(),
                slots_to_next_jito_leader=None,
            )

            decision = await agent.decide(ctx)
            tracker.update(
                result.bundle_id,
                agent_reasoning=decision.reasoning,
                agent_decision=asdict(decision),
            )

            if decision.action == "abort":
                logger.warning(f"[Main] Agent decided to abort")
                break

            if decision.action == "hold" and decision.hold_slots > 0:
                wait_ms = decision.hold_slots * 400
                logger.info(
                    f"[Main] Agent holding {decision.hold_slots} slots ({wait_ms}ms)"
                )
                await asyncio.sleep(wait_ms / 1000)

            tip_percentile = decision.new_tip_percentile
            if decision.refresh_blockhash:
                bh = None  # force re-fetch at top of loop

            retry_of = result.bundle_id
            continue  # next attempt

        # ── Success path: wait for confirmation ───────────────────────────
        logger.info(f"[Main] Bundle {result.bundle_id} submitted – tracking...")
        await _wait_for_status(tracker, result.bundle_id, "confirmed", 30.0)
        break


async def _wait_for_status(
    tracker: LifecycleTracker,
    bundle_id: str,
    target: str,
    timeout_s: float,
) -> None:
    ORDER = ["submitted", "processed", "confirmed", "finalized"]
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        await tracker.poll_pending()
        e = tracker.get(bundle_id)
        if e is None:
            break
        if e.status == "failed":
            break
        if ORDER.index(e.status) >= ORDER.index(target):
            slot = e.confirmed_slot or e.processed_slot or "?"
            logger.info(f"[Main] {bundle_id} reached '{e.status}' at slot {slot}")
            break
        await asyncio.sleep(POLL_INTERVAL_S)


# ── Summary ───────────────────────────────────────────────────────────────────


def _print_summary(tracker: LifecycleTracker, sm: SlotMonitor) -> None:
    all_e = tracker.get_all()
    counts = {
        s: sum(1 for e in all_e if e.status == s)
        for s in ("finalized", "confirmed", "processed", "failed", "submitted")
    }
    deltas = [
        e.latency_processed_to_confirmed
        for e in all_e
        if e.latency_processed_to_confirmed
    ]
    avg_delta = sum(deltas) / len(deltas) if deltas else 0
    grade = sm.network_health_grade()
    ai_count = sum(1 for e in all_e if e.agent_decision)
    failure_map: dict[str, int] = {}
    for e in all_e:
        if e.failure_type:
            failure_map[e.failure_type] = failure_map.get(e.failure_type, 0) + 1

    logger.info("\n" + "═" * 56)
    logger.info("  LIFECYCLE SUMMARY")
    logger.info("─" * 56)
    logger.info(f"  Total submitted          : {len(all_e)}")
    logger.info(f"  Finalized                : {counts['finalized']}")
    logger.info(f"  Confirmed                : {counts['confirmed']}")
    logger.info(f"  Processed                : {counts['processed']}")
    logger.info(f"  Failed                   : {counts['failed']}")
    logger.info(f"  AI agent invocations     : {ai_count}")
    if failure_map:
        logger.info(f"  Failure breakdown        : {failure_map}")
    if avg_delta:
        logger.info(
            f"  Avg P→C latency          : {avg_delta:.0f} ms  (grade {grade})"
        )
    logger.info(f"  Skipped slots seen       : {sm.skipped_slot_count}")
    logger.info("  Lifecycle log            : logs/lifecycle.json")
    logger.info("═" * 56 + "\n")


if __name__ == "__main__":
    asyncio.run(main())
