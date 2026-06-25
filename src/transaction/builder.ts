import {
  Connection,
  Keypair,
  PublicKey,
  Transaction,
  TransactionInstruction,
  ComputeBudgetProgram,
  SystemProgram,
  BlockhashWithExpiryBlockHeight,
} from '@solana/web3.js';
import { MEMO_PROGRAM_ID } from '../config';
import { logger } from '../utils/logger';

export interface BlockhashInfo {
  blockhash: string;
  lastValidBlockHeight: number;
  fetchedAtSlot: number;
  fetchedAtMs: number;
}

/**
 * TransactionBuilder constructs demo transactions for the smart-tx stack.
 *
 * In a production system you'd replace buildMemoTransaction() with whatever
 * domain logic you need (swaps, transfers, CPI calls, etc.).
 *
 * Key rule enforced here:
 *   getLatestBlockhash() is ALWAYS called at "confirmed" commitment and
 *   ALWAYS immediately before signing, to maximise the valid-block window.
 *   (This is why you never use "finalized" – see README Q2.)
 */
export class TransactionBuilder {
  private memoProgram = new PublicKey(MEMO_PROGRAM_ID);

  constructor(private connection: Connection) {}

  // ── Blockhash ─────────────────────────────────────────────────────────────

  /**
   * Fetch the most recent blockhash at "confirmed" commitment.
   * Always use this method – never use "finalized" for time-sensitive txns.
   */
  async getBlockhash(currentSlot: number): Promise<BlockhashInfo> {
    const result: BlockhashWithExpiryBlockHeight =
      await this.connection.getLatestBlockhash('confirmed');
    return {
      blockhash: result.blockhash,
      lastValidBlockHeight: result.lastValidBlockHeight,
      fetchedAtSlot: currentSlot,
      fetchedAtMs: Date.now(),
    };
  }

  /**
   * Returns how many slots old the given blockhash info is.
   * A blockhash expires after ~150 slots.
   */
  blockhashAge(info: BlockhashInfo, currentSlot: number): number {
    return Math.max(0, currentSlot - info.fetchedAtSlot);
  }

  // ── Transaction construction ──────────────────────────────────────────────

  /**
   * Build a simple memo transaction that records a message on-chain.
   * Used as the payload for demo bundle submissions.
   *
   * Includes a ComputeBudget instruction so the transaction's priority fee
   * is explicit (separate from the Jito bundle tip).
   */
  async buildMemoTransaction(
    payer: Keypair,
    message: string,
    blockhashInfo: BlockhashInfo,
    computeUnitLimit = 50_000
  ): Promise<Transaction> {
    const tx = new Transaction();

    // Set compute budget (allows larger/more complex txns to be specific)
    tx.add(
      ComputeBudgetProgram.setComputeUnitLimit({
        units: computeUnitLimit,
      })
    );

    // Memo instruction
    tx.add(
      new TransactionInstruction({
        keys: [{ pubkey: payer.publicKey, isSigner: true, isWritable: false }],
        programId: this.memoProgram,
        data: Buffer.from(message, 'utf-8'),
      })
    );

    tx.recentBlockhash = blockhashInfo.blockhash;
    tx.feePayer = payer.publicKey;
    tx.sign(payer);

    logger.debug(`[Builder] Built memo tx: "${message}"`, {
      blockhash: blockhashInfo.blockhash,
      fetchedAtSlot: blockhashInfo.fetchedAtSlot,
    });

    return tx;
  }

  /**
   * Build a SOL self-transfer (useful as a no-op bundle payload on devnet).
   */
  async buildSelfTransfer(
    payer: Keypair,
    lamports: number,
    blockhashInfo: BlockhashInfo
  ): Promise<Transaction> {
    const tx = new Transaction();

    tx.add(
      ComputeBudgetProgram.setComputeUnitLimit({ units: 3_000 })
    );

    tx.add(
      SystemProgram.transfer({
        fromPubkey: payer.publicKey,
        toPubkey: payer.publicKey,
        lamports,
      })
    );

    tx.recentBlockhash = blockhashInfo.blockhash;
    tx.feePayer = payer.publicKey;
    tx.sign(payer);

    return tx;
  }

  // ── Fault injection helpers ───────────────────────────────────────────────

  /**
   * Returns a BlockhashInfo whose blockhash is artificially aged.
   * When submitted this will fail with BlockhashNotFound, which triggers
   * the AI agent's fault-injection scenario.
   *
   * Strategy: use a real blockhash but set fetchedAtSlot to 151 slots
   * before the current slot so the stack believes it is already expired.
   * The bundle submitter will attempt to send it; the block engine will
   * reject it with BlockhashNotFound.
   */
  async getAgedBlockhash(currentSlot: number): Promise<BlockhashInfo> {
    const result = await this.connection.getLatestBlockhash('confirmed');
    const artificiallyOldSlot = currentSlot - 151; // already expired
    logger.warn(
      `[Builder] ⚠ FAULT INJECTION: using aged blockhash ` +
        `(real slot ${currentSlot}, recorded as slot ${artificiallyOldSlot})`
    );
    return {
      blockhash: result.blockhash,
      lastValidBlockHeight: result.lastValidBlockHeight,
      fetchedAtSlot: artificiallyOldSlot,
      fetchedAtMs: Date.now() - 60_000,
    };
  }
}
