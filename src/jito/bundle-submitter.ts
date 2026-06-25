import {
  Connection,
  Keypair,
  PublicKey,
  SystemProgram,
  Transaction,
  VersionedTransaction,
} from '@solana/web3.js';
import axios, { AxiosInstance } from 'axios';
import bs58 from 'bs58';
import { config, JITO_TIP_ACCOUNTS } from '../config';
import { logger } from '../utils/logger';

// ── Types ─────────────────────────────────────────────────────────────────────

export interface BundleSubmitOptions {
  transactions: (Transaction | VersionedTransaction)[];
  tipLamports: number;
  tipPercentile: number;
  payer: Keypair;
}

export type BundleStatus =
  | 'submitted'
  | 'landed'
  | 'invalid'
  | 'failed'
  | 'timeout';

export interface BundleResult {
  bundleId: string;
  signatures: string[];
  submittedAt: number;
  submittedSlot?: number;
  status: BundleStatus;
  jitoError?: string;
}

interface JitoRpcResponse<T> {
  jsonrpc: string;
  id: number;
  result?: T;
  error?: { code: number; message: string };
}

// ── BundleSubmitter ───────────────────────────────────────────────────────────
/**
 * Constructs, signs, and submits Jito bundles.
 *
 * In SIMULATION_MODE the transactions are sent as regular RPC transactions
 * so the stack can be tested on devnet (where the Jito block engine is
 * not available).
 */
export class BundleSubmitter {
  private http: AxiosInstance;
  private bundleIdCounter = 0;

  constructor(private connection: Connection) {
    this.http = axios.create({
      baseURL: config.jitoBlockEngineUrl,
      timeout: 15_000,
      headers: { 'Content-Type': 'application/json' },
    });
  }

  /**
   * Submit a Jito bundle.
   *
   * The caller is responsible for building the "payload" transactions.
   * This method adds the tip instruction as the LAST transaction in the
   * bundle (Jito convention: tip tx is always the final tx).
   */
  async submit(opts: BundleSubmitOptions): Promise<BundleResult> {
    const { transactions, tipLamports, tipPercentile, payer } = opts;

    // Pick a random tip account to reduce contention
    const tipAccount = new PublicKey(
      JITO_TIP_ACCOUNTS[Math.floor(Math.random() * JITO_TIP_ACCOUNTS.length)]
    );

    // Build tip transaction (simple SOL transfer)
    const tipTx = new Transaction();
    tipTx.add(
      SystemProgram.transfer({
        fromPubkey: payer.publicKey,
        toPubkey: tipAccount,
        lamports: tipLamports,
      })
    );

    const allTxs = [...transactions, tipTx];
    const submittedAt = Date.now();
    const signatures: string[] = [];

    // ── Serialise ────────────────────────────────────────────────────────────
    const encoded: string[] = [];
    for (const tx of allTxs) {
      let serialised: Uint8Array;
      if (tx instanceof VersionedTransaction) {
        serialised = tx.serialize();
      } else {
        serialised = tx.serialize({ requireAllSignatures: true });
      }
      encoded.push(bs58.encode(Buffer.from(serialised)));

      // Extract signature for lifecycle tracking
      if (tx instanceof VersionedTransaction) {
        const sig = tx.signatures[0];
        if (sig) signatures.push(bs58.encode(Buffer.from(sig)));
      } else {
        const sig = tx.signatures[0]?.signature;
        if (sig) signatures.push(bs58.encode(Buffer.from(sig)));
      }
    }

    logger.info(`[Bundle] Submitting ${allTxs.length} txs, tip=${tipLamports} lamports (${tipPercentile}th pct)`, {
      tipAccount: tipAccount.toBase58(),
      simulationMode: config.simulationMode,
    });

    // ── Submit ───────────────────────────────────────────────────────────────
    if (config.simulationMode) {
      return this.simulatedSubmit(transactions, tipTx, payer, tipLamports, tipPercentile, submittedAt);
    }

    return this.jitoSubmit(encoded, tipLamports, tipPercentile, submittedAt, signatures);
  }

  /**
   * Poll Jito for bundle landing status (max ~30 s).
   * Returns when the bundle reaches a terminal state or times out.
   */
  async waitForLanding(
    bundleId: string,
    timeoutMs = 30_000
  ): Promise<{ status: BundleStatus; slot?: number; signatures?: string[] }> {
    const deadline = Date.now() + timeoutMs;
    const pollInterval = 2_000;

    while (Date.now() < deadline) {
      await sleep(pollInterval);

      try {
        const resp = await this.http.post<
          JitoRpcResponse<{ value: BundleStatusValue[] }>
        >('/api/v1/bundles', {
          jsonrpc: '2.0',
          id: 1,
          method: 'getBundleStatuses',
          params: [[bundleId]],
        });

        const values = resp.data.result?.value ?? [];
        if (values.length === 0) continue;

        const v = values[0];
        logger.debug(`[Bundle] Status poll: ${bundleId} → ${v.confirmation_status}`, {
          slot: v.slot,
          err: v.err,
        });

        if (v.err?.Ok === false || v.err?.Err) {
          return { status: 'failed' };
        }
        if (v.confirmation_status === 'confirmed' || v.confirmation_status === 'finalized') {
          return {
            status: 'landed',
            slot: v.slot,
            signatures: v.transactions,
          };
        }
      } catch (err) {
        logger.debug(`[Bundle] Status poll error: ${(err as Error).message}`);
      }
    }

    return { status: 'timeout' };
  }

  // ── Private helpers ───────────────────────────────────────────────────────

  private async jitoSubmit(
    encodedTxs: string[],
    tipLamports: number,
    tipPercentile: number,
    submittedAt: number,
    signatures: string[]
  ): Promise<BundleResult> {
    try {
      const resp = await this.http.post<JitoRpcResponse<string>>(
        '/api/v1/bundles',
        {
          jsonrpc: '2.0',
          id: ++this.bundleIdCounter,
          method: 'sendBundle',
          params: [encodedTxs],
        }
      );

      if (resp.data.error) {
        throw new Error(resp.data.error.message);
      }

      const bundleId = resp.data.result!;
      logger.info(`[Bundle] Accepted by Jito: ${bundleId}`);

      return {
        bundleId,
        signatures,
        submittedAt,
        status: 'submitted',
      };
    } catch (err) {
      const msg = (err as Error).message;
      logger.error(`[Bundle] Jito submission failed: ${msg}`);
      return {
        bundleId: `err-${Date.now()}`,
        signatures,
        submittedAt,
        status: 'failed',
        jitoError: msg,
      };
    }
  }

  /**
   * Simulation mode: submit transactions individually via RPC so devnet
   * lifecycle tracking still works end-to-end.
   */
  private async simulatedSubmit(
    payloadTxs: (Transaction | VersionedTransaction)[],
    tipTx: Transaction,
    _payer: Keypair,
    tipLamports: number,
    tipPercentile: number,
    submittedAt: number
  ): Promise<BundleResult> {
    const signatures: string[] = [];
    const bundleId = `sim-${Date.now()}-${++this.bundleIdCounter}`;

    // Submit each payload transaction
    for (const tx of payloadTxs) {
      try {
        let sig: string;
        if (tx instanceof VersionedTransaction) {
          sig = await this.connection.sendTransaction(tx, {
            skipPreflight: false,
            maxRetries: 0,
          });
        } else {
          sig = await this.connection.sendTransaction(tx, [], {
            skipPreflight: false,
            maxRetries: 0,
          });
        }
        signatures.push(sig);
        logger.debug(`[Bundle/Sim] Payload tx sent: ${sig}`);
      } catch (err) {
        const msg = (err as Error).message;
        logger.error(`[Bundle/Sim] Payload tx failed: ${msg}`);
        return {
          bundleId,
          signatures,
          submittedAt,
          status: 'failed',
          jitoError: msg,
        };
      }
    }

    // Send tip tx (best-effort; not strictly needed for sim)
    try {
      const tipSig = await this.connection.sendTransaction(tipTx, [], {
        skipPreflight: true,
        maxRetries: 0,
      });
      signatures.push(tipSig);
      logger.debug(`[Bundle/Sim] Tip tx sent: ${tipSig} (${tipLamports} lamports, ${tipPercentile}th pct)`);
    } catch {
      // Tip send failure is non-fatal in sim mode
    }

    return {
      bundleId,
      signatures,
      submittedAt,
      status: 'submitted',
    };
  }
}

// ── Wire types ────────────────────────────────────────────────────────────────

interface BundleStatusValue {
  bundle_id: string;
  transactions: string[];
  slot: number;
  confirmation_status: 'processed' | 'confirmed' | 'finalized';
  err: { Ok?: boolean; Err?: string } | null;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
