from __future__ import annotations
import asyncio
import time
from dataclasses import dataclass
from typing import Optional
import httpx
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.hash import Hash
from solders.transaction import Transaction
from solders.instruction import Instruction, AccountMeta
from cairn.config import MEMO_PROGRAM_ID, COMPUTE_BUDGET_PROGRAM_ID
from cairn.utils.logger import logger


@dataclass
class BlockhashInfo:
    blockhash: str
    last_valid_block_height: int
    fetched_at_slot: int
    fetched_at_ms: float  # wall-clock unix ms


class TransactionBuilder:
    """
    Constructs demo transactions and manages blockhash state.

    One rule enforced unconditionally: getLatestBlockhash is ALWAYS called
    with commitment="confirmed" and ALWAYS immediately before signing.
    There is no parameter to override this.  See README Q2 for why.
    """

    def __init__(self, rpc_url: str) -> None:
        self._rpc = rpc_url

    async def get_blockhash(self, current_slot: int) -> BlockhashInfo:
        """Fetch a fresh blockhash at 'confirmed' commitment."""
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                self._rpc,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "getLatestBlockhash",
                    "params": [{"commitment": "confirmed"}],
                },
            )
            data = resp.json()
            val = data["result"]["value"]
        return BlockhashInfo(
            blockhash=val["blockhash"],
            last_valid_block_height=val["lastValidBlockHeight"],
            fetched_at_slot=current_slot,
            fetched_at_ms=time.time() * 1000,
        )

    def blockhash_age(self, info: BlockhashInfo, current_slot: int) -> int:
        return max(0, current_slot - info.fetched_at_slot)

    async def build_memo_transaction(
        self,
        payer: Keypair,
        message: str,
        bh: BlockhashInfo,
        compute_units: int = 50_000,
    ) -> Transaction:
        # SetComputeUnitLimit: ix discriminator = 0x02, then u32 LE
        cu_data = bytes([2]) + compute_units.to_bytes(4, "little")
        cu_ix = Instruction(
            Pubkey.from_string(COMPUTE_BUDGET_PROGRAM_ID),
            cu_data,
            [],
        )

        memo_ix = Instruction(
            Pubkey.from_string(MEMO_PROGRAM_ID),
            message.encode("utf-8"),
            [AccountMeta(payer.pubkey(), True, False)],
        )

        tx = Transaction.new_signed_with_payer(
            [cu_ix, memo_ix],
            payer.pubkey(),
            [payer],
            Hash.from_string(bh.blockhash),
        )
        logger.debug(f"[Builder] Memo tx: '{message[:60]}' bh={bh.blockhash[:8]}…")
        return tx

    async def get_aged_blockhash(self, current_slot: int) -> BlockhashInfo:
        """
        Fault injection: return a real blockhash recorded as 151 slots old.

        When submitted this will fail with BlockhashNotFound, which triggers
        the AI agent's blockhash_expired reasoning path.
        """
        real = await self.get_blockhash(current_slot)
        aged = BlockhashInfo(
            blockhash=real.blockhash,
            last_valid_block_height=real.last_valid_block_height,
            fetched_at_slot=current_slot - 151,  # already expired
            fetched_at_ms=real.fetched_at_ms - 62_000,
        )
        logger.warning(
            f"[Builder] ⚠ FAULT INJECTION: blockhash recorded as slot "
            f"{aged.fetched_at_slot} (age=151, already expired)"
        )
        return aged
