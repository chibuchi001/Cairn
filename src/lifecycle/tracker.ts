import fs from 'fs';
import path from 'path';
import { Connection } from '@solana/web3.js';
import { GeyserClient, TransactionUpdateEvent, SlotUpdateEvent } from '../geyser/client';
import { FailureType } from './classifier';
import { AgentDecision } from '../agent';
import { logger } from '../utils/logger';

// ── Types ─────────────────────────────────────────────────────────────────────

export type CommitmentStatus =
  | 'submitted'
  | 'processed'
  | 'confirmed'
  | 'finalized'
  | 'failed'
  | 'pending';

export interface LifecycleEntry {
  bundleId: string;
  attempt: number;
  submittedAt: number;         // unix ms
  submittedSlot: number;
  tipLamports: number;
  tipPercentile: number;
  blockhash: string;
  blockhashSlot: number;       // slot when blockhash was fetched
  status: CommitmentStatus;

  // Commitment timestamps (unix ms)
  processedAt?: number;
  processedSlot?: number;
  confirmedAt?: number;
  confirmedSlot?: number;
  finalizedAt?: number;
  finalizedSlot?: number;

  // Failure info
  failureType?: FailureType;
  failureReason?: string;

  // AI agent
  agentReasoning?: string;
  agentDecision?: AgentDecision;

  // Derived latencies (ms)
  latencyToProcessed?: number;
  latencyProcessedToConfirmed?: number;   // ← key network-health metric
  latencyConfirmedToFinalized?: number;

  // Link to retry
  retryOf?: string;

  // Transaction signatures in the bundle
  signatures?: string[];
}

// ── LifecycleTracker ──────────────────────────────────────────────────────────
/**
 * Tracks every bundle through Submitted → Processed → Confirmed → Finalized.
 *
 * Update sources (in priority order):
 *  1. Yellowstone gRPC transaction events (real-time)
 *  2. Jito getBundleStatuses polling (for bundles without stream coverage)
 *  3. RPC getSignatureStatuses polling (fallback)
 */
export class LifecycleTracker {
  private entries: Map<string, LifecycleEntry> = new Map();
  private logPath: string;

  /** Map from tx signature → bundleId for Geyser cross-reference */
  private sigToBundleId: Map<string, string> = new Map();

  constructor(
    private geyser: GeyserClient,
    private connection: Connection,
    logPath = path.join(process.cwd(), 'logs', 'lifecycle.json')
  ) {
    this.logPath = logPath;
    this.ensureDir();
    this.loadExisting();

    // Listen for stream updates
    this.geyser.on('transaction', (e: TransactionUpdateEvent) =>
      this.onTransactionUpdate(e)
    );
    this.geyser.on('slot', (e: SlotUpdateEvent) => this.onSlotUpdate(e));
  }

  // ── Public API ────────────────────────────────────────────────────────────

  record(entry: LifecycleEntry): void {
    this.entries.set(entry.bundleId, entry);

    // Register all signatures for stream lookup
    for (const sig of entry.signatures ?? []) {
      this.sigToBundleId.set(sig, entry.bundleId);
      this.geyser.watchSignature(sig);
    }

    this.persist();
    logger.info(`[Lifecycle] Recorded bundle ${entry.bundleId}`, {
      status: entry.status,
      slot: entry.submittedSlot,
      tip: entry.tipLamports,
    });
  }

  update(bundleId: string, patch: Partial<LifecycleEntry>): void {
    const existing = this.entries.get(bundleId);
    if (!existing) {
      logger.warn(`[Lifecycle] update() called for unknown bundle: ${bundleId}`);
      return;
    }

    const updated: LifecycleEntry = { ...existing, ...patch };

    // Auto-compute latencies
    if (updated.processedAt && updated.submittedAt) {
      updated.latencyToProcessed = updated.processedAt - updated.submittedAt;
    }
    if (updated.confirmedAt && updated.processedAt) {
      updated.latencyProcessedToConfirmed =
        updated.confirmedAt - updated.processedAt;
    }
    if (updated.finalizedAt && updated.confirmedAt) {
      updated.latencyConfirmedToFinalized =
        updated.finalizedAt - updated.confirmedAt;
    }

    this.entries.set(bundleId, updated);
    this.persist();

    logger.info(`[Lifecycle] Updated ${bundleId}`, {
      status: updated.status,
      ...patch,
    });
  }

  get(bundleId: string): LifecycleEntry | undefined {
    return this.entries.get(bundleId);
  }

  getAll(): LifecycleEntry[] {
    return Array.from(this.entries.values());
  }

  /**
   * Success rate over the last N bundles (processed | confirmed | finalized).
   */
  recentSuccessRate(n = 10): number {
    const recent = this.getAll().slice(-n);
    if (recent.length === 0) return 0;
    const ok = recent.filter((e) =>
      ['processed', 'confirmed', 'finalized'].includes(e.status)
    );
    return ok.length / recent.length;
  }

  /**
   * For bundles in 'submitted' state with signatures, poll RPC for status.
   * Call this every few seconds from the main loop.
   */
  async pollPending(): Promise<void> {
    const pending = this.getAll().filter(
      (e) => e.status === 'submitted' || e.status === 'pending'
    );

    for (const entry of pending) {
      const sigs = entry.signatures ?? [];
      if (sigs.length === 0) continue;

      try {
        const statuses = await this.connection.getSignatureStatuses(sigs, {
          searchTransactionHistory: false,
        });

        for (let i = 0; i < sigs.length; i++) {
          const s = statuses.value[i];
          if (!s) continue;

          const now = Date.now();
          const slot = s.slot;

          if (s.err) {
            this.update(entry.bundleId, {
              status: 'failed',
              failureReason: JSON.stringify(s.err),
            });
            break; // one failed sig = bundle failed
          }

          if (
            s.confirmationStatus === 'finalized' &&
            entry.status !== 'finalized'
          ) {
            this.update(entry.bundleId, {
              status: 'finalized',
              finalizedAt: now,
              finalizedSlot: slot,
              ...(entry.confirmedAt ? {} : { confirmedAt: now, confirmedSlot: slot }),
              ...(entry.processedAt ? {} : { processedAt: now, processedSlot: slot }),
            });
          } else if (
            s.confirmationStatus === 'confirmed' &&
            entry.status !== 'confirmed' &&
            entry.status !== 'finalized'
          ) {
            this.update(entry.bundleId, {
              status: 'confirmed',
              confirmedAt: now,
              confirmedSlot: slot,
              ...(entry.processedAt ? {} : { processedAt: now, processedSlot: slot }),
            });
          } else if (
            s.confirmationStatus === 'processed' &&
            entry.status === 'submitted'
          ) {
            this.update(entry.bundleId, {
              status: 'processed',
              processedAt: now,
              processedSlot: slot,
            });
          }
        }
      } catch {
        // Non-fatal; retry next poll cycle
      }
    }
  }

  // ── Stream handlers ───────────────────────────────────────────────────────

  private onTransactionUpdate(event: TransactionUpdateEvent): void {
    const bundleId = this.sigToBundleId.get(event.signature);
    if (!bundleId) return;

    const entry = this.entries.get(bundleId);
    if (!entry) return;

    const now = Date.now();

    if (event.err) {
      if (entry.status !== 'failed') {
        this.update(bundleId, {
          status: 'failed',
          processedAt: now,
          processedSlot: event.slot,
          failureReason: JSON.stringify(event.err),
        });
      }
    } else if (entry.status === 'submitted') {
      this.update(bundleId, {
        status: 'processed',
        processedAt: now,
        processedSlot: event.slot,
      });
    }
  }

  private onSlotUpdate(event: SlotUpdateEvent): void {
    const { slot, status } = event;

    if (status !== 'confirmed' && status !== 'finalized') return;

    // Check if any pending entries have a processedSlot at or before this slot
    for (const [bundleId, entry] of this.entries) {
      if (
        status === 'confirmed' &&
        entry.processedSlot !== undefined &&
        entry.processedSlot <= slot &&
        entry.status === 'processed'
      ) {
        this.update(bundleId, {
          status: 'confirmed',
          confirmedAt: Date.now(),
          confirmedSlot: slot,
        });
      }

      if (
        status === 'finalized' &&
        entry.confirmedSlot !== undefined &&
        entry.confirmedSlot <= slot &&
        entry.status === 'confirmed'
      ) {
        this.update(bundleId, {
          status: 'finalized',
          finalizedAt: Date.now(),
          finalizedSlot: slot,
        });
      }
    }
  }

  // ── Persistence ───────────────────────────────────────────────────────────

  private ensureDir(): void {
    const dir = path.dirname(this.logPath);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
  }

  private loadExisting(): void {
    if (!fs.existsSync(this.logPath)) return;
    try {
      const data = JSON.parse(fs.readFileSync(this.logPath, 'utf-8')) as LifecycleEntry[];
      if (Array.isArray(data)) {
        data.forEach((e) => this.entries.set(e.bundleId, e));
        logger.info(
          `[Lifecycle] Loaded ${data.length} existing entries from ${this.logPath}`
        );
      }
    } catch {
      logger.warn('[Lifecycle] Could not parse existing lifecycle log – starting fresh');
    }
  }

  private persist(): void {
    const data = Array.from(this.entries.values());
    fs.writeFileSync(this.logPath, JSON.stringify(data, null, 2), 'utf-8');
  }
}
