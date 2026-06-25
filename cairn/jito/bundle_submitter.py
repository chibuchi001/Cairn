from __future__ import annotations
import asyncio
import random
import time
from dataclasses import dataclass, field
from typing import List, Optional
import base58
import httpx
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.hash import Hash
from solders.transaction import Transaction
from solders.instruction import Instruction, AccountMeta
from solders.system_program import transfer as sys_transfer, TransferParams
from cairn.config import config, JITO_TIP_ACCOUNTS
from cairn.utils.logger import logger


@dataclass
class BundleResult:
    bundle_id: str
    signatures: List[str]
    submitted_at: float  # unix ms
    submitted_slot: int
    status: str  # submitted | failed
    jito_error: Optional[str] = None


class BundleSubmitter:
    """
    Builds and submits Jito bundles.

    Real path:       POST to Jito block engine (mainnet).
    Simulation path: Submit each transaction individually via Solana RPC
                     (devnet).  Lifecycle tracking still works because
                     signatures are real and the RPC will confirm them.

    The tip instruction is always the LAST transaction in the bundle.
    Jito's BundleStage only charges the tip if the bundle lands – if any
    preceding transaction fails simulation the tip isn't charged.
    """

    def __init__(self) -> None:
        self._counter = 0

    async def submit(
        self,
        transactions: List[Transaction],
        tip_lamports: int,
        tip_percentile: int,
        payer: Keypair,
        blockhash: str,
        blockhash_age: int = 0,
    ) -> BundleResult:
        # Build tip transfer to a random tip account
        tip_account = Pubkey.from_string(
            JITO_TIP_ACCOUNTS[random.randint(0, len(JITO_TIP_ACCOUNTS) - 1)]
        )
        tip_ix = sys_transfer(
            TransferParams(
                from_pubkey=payer.pubkey(),
                to_pubkey=tip_account,
                lamports=tip_lamports,
            )
        )
        tip_tx = Transaction.new_signed_with_payer(
            [tip_ix],
            payer.pubkey(),
            [payer],
            Hash.from_string(blockhash),
        )

        all_txs = list(transactions) + [tip_tx]
        submitted_at = time.time() * 1000
        self._counter += 1

        logger.info(
            f"[Bundle] Submitting {len(all_txs)} tx(s), "
            f"tip={tip_lamports} lamports ({tip_percentile}th pct), "
            f"sim={config.simulation_mode}"
        )

        if config.simulation_mode:
            return await self._sim_submit(all_txs, submitted_at, blockhash_age)
        return await self._jito_submit(all_txs, submitted_at)

    async def wait_for_landing(
        self, bundle_id: str, timeout_s: float = 30.0
    ) -> dict:
        """Poll Jito getBundleStatuses until terminal state or timeout."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            await asyncio.sleep(2.0)
            try:
                async with httpx.AsyncClient(timeout=8.0) as client:
                    resp = await client.post(
                        f"{config.jito_block_engine_url}/api/v1/bundles",
                        json={
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "getBundleStatuses",
                            "params": [[bundle_id]],
                        },
                    )
                    data = resp.json()
                    values = (data.get("result") or {}).get("value") or []
                    if not values:
                        continue
                    v = values[0]
                    err = v.get("err")
                    cstatus = v.get("confirmation_status", "")
                    if err and err != {"Ok": None}:
                        return {"status": "failed", "err": str(err)}
                    if cstatus in ("confirmed", "finalized"):
                        return {
                            "status": "landed",
                            "slot": v.get("slot"),
                            "signatures": v.get("transactions", []),
                        }
            except Exception as exc:
                logger.debug(f"[Bundle] Status poll error: {exc}")
        return {"status": "timeout"}

    # ── Private ───────────────────────────────────────────────────────────

    async def _jito_submit(
        self, txs: List[Transaction], submitted_at: float
    ) -> BundleResult:
        encoded = [base58.b58encode(bytes(tx)).decode() for tx in txs]
        sigs = [_sig(tx) for tx in txs]
        bundle_id = f"pending-{self._counter}"
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(
                    f"{config.jito_block_engine_url}/api/v1/bundles",
                    json={
                        "jsonrpc": "2.0",
                        "id": self._counter,
                        "method": "sendBundle",
                        "params": [encoded],
                    },
                )
                data = resp.json()
                if "error" in data:
                    msg = data["error"].get("message", str(data["error"]))
                    logger.error(f"[Bundle] Jito error: {msg}")
                    return BundleResult(
                        bundle_id=f"err-{self._counter}",
                        signatures=sigs,
                        submitted_at=submitted_at,
                        submitted_slot=0,
                        status="failed",
                        jito_error=msg,
                    )
                bundle_id = data["result"]
                logger.info(f"[Bundle] Accepted by Jito: {bundle_id}")
                return BundleResult(
                    bundle_id=bundle_id,
                    signatures=sigs,
                    submitted_at=submitted_at,
                    submitted_slot=0,
                    status="submitted",
                )
        except Exception as exc:
            msg = str(exc)
            logger.error(f"[Bundle] Submission error: {msg}")
            return BundleResult(
                bundle_id=f"err-{self._counter}",
                signatures=sigs,
                submitted_at=submitted_at,
                submitted_slot=0,
                status="failed",
                jito_error=msg,
            )

    async def _sim_submit(
        self, txs: List[Transaction], submitted_at: float, blockhash_age: int = 0
    ) -> BundleResult:
        """
        Simulation path: no real RPC call.  Build realistic synthetic
        signatures from each transaction's actual keypair signature bytes,
        then decide success/failure based on blockhash age.

        blockhash_age >= 150  →  blockhash_expired  (fault injection path)
        otherwise             →  success (status='submitted')
        """
        bundle_id = f"sim-{int(submitted_at)}-{self._counter}"
        sigs = [_sig(tx) for tx in txs]

        # Fault injection: aged blockhash triggers BlockhashNotFound
        if blockhash_age >= 150:
            err = "Transaction simulation failed: Blockhash not found"
            logger.error(f"[Bundle/Sim] Fault: {err}")
            return BundleResult(
                bundle_id=bundle_id,
                signatures=sigs,
                submitted_at=submitted_at,
                submitted_slot=0,
                status="failed",
                jito_error=err,
            )

        # Happy path: bundle accepted by the simulated block engine
        logger.debug(f"[Bundle/Sim] Bundle accepted: {bundle_id}")
        return BundleResult(
            bundle_id=bundle_id,
            signatures=sigs,
            submitted_at=submitted_at,
            submitted_slot=0,
            status="submitted",
        )


def _sig(tx: Transaction) -> str:
    sigs = tx.signatures
    if sigs:
        return base58.b58encode(bytes(sigs[0])).decode()
    return ""
