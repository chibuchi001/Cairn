import { EventEmitter } from 'events';
import { Connection } from '@solana/web3.js';
import { GeyserClient, SlotUpdateEvent } from './client';
import { logger } from '../utils/logger';

export interface LeaderWindow {
  nextLeaderSlot: number;
  slotsAway: number;
  leaderIdentity?: string;
}

export interface SkipEvent {
  fromSlot: number;
  toSlot: number;
  count: number;
}

// Network health expressed as a letter grade based on the processed→confirmed
// latency. Under normal mainnet conditions this averages ~1.8–2.2 s.
// Anything above 5 s is a red flag – validators are struggling to vote.
export type HealthGrade = 'A' | 'B' | 'C' | 'D' | 'F';

/**
 * SlotMonitor tracks the live slot head and exposes network health signals
 * that the AI agent and bundle submitter use to make decisions.
 *
 * Two things that bit us during testing and are worth knowing:
 *
 *  1. The Geyser stream sends slot events out of order sometimes. We see a
 *     "confirmed" event for slot N before the "processed" event for slot N.
 *     That's why the latency calculation guards on processedTimes.get(slot)
 *     rather than assuming ordering.
 *
 *  2. "completed" and "createdBank" both mean the block is being built – they
 *     both come before "processed". Treat them the same as processed for our
 *     current-slot tracking purposes.
 */
export class SlotMonitor extends EventEmitter {
  private _currentSlot = 0;
  private _confirmedSlot = 0;
  private _finalizedSlot = 0;

  // slot → wall-clock ms when we first saw it processed
  private processedTimes: Map<number, number> = new Map();
  private confirmedTimes: Map<number, number> = new Map();

  // ring buffer: processed→confirmed latency per slot (ms)
  private latencyBuffer: number[] = [];

  // skip detection: track the last processed slot we actually observed
  private lastProcessedSlot = 0;
  private _skippedSlotCount = 0;

  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private slotLeaders: string[] = [];
  private leadersRefreshedAtSlot = 0;

  constructor(
    private geyser: GeyserClient,
    private connection: Connection
  ) {}

  async start(): Promise<void> {
    if (this.geyser.connected) {
      this.geyser.on('slot', (e: SlotUpdateEvent) => this.onSlotUpdate(e));
      logger.info('[SlotMonitor] Listening via Geyser');
    } else {
      // Fallback: poll RPC every 400 ms (one slot)
      this.pollTimer = setInterval(() => this.pollSlot(), 400);
      logger.info('[SlotMonitor] Geyser unavailable – polling RPC for slot');
    }

    // Also attach to geyser 'connected' event in case it connects later
    this.geyser.on('connected', () => {
      if (this.pollTimer) {
        clearInterval(this.pollTimer);
        this.pollTimer = null;
      }
      this.geyser.on('slot', (e: SlotUpdateEvent) => this.onSlotUpdate(e));
      logger.info('[SlotMonitor] Switched to Geyser slot feed');
    });

    // Seed with current slot immediately
    await this.pollSlot();
  }

  stop(): void {
    if (this.pollTimer) clearInterval(this.pollTimer);
  }

  get currentSlot(): number {
    return this._currentSlot;
  }
  get confirmedSlot(): number {
    return this._confirmedSlot;
  }
  get finalizedSlot(): number {
    return this._finalizedSlot;
  }
  get skippedSlotCount(): number {
    return this._skippedSlotCount;
  }

  /**
   * Rolling average of processed→confirmed latency over the last N slots.
   *
   * This is the single most useful real-time network health signal. During
   * a healthy epoch it sits around 1.8–2.2 s on mainnet. When it climbs
   * above 5 s you're looking at either heavy congestion or validators that
   * are falling behind on votes – both are signals to raise tip percentile
   * or hold submission until conditions improve.
   */
  averageProcessedToConfirmedMs(n = 20): number {
    if (this.latencyBuffer.length === 0) return 2_000;
    const slice = this.latencyBuffer.slice(-n);
    return slice.reduce((a, b) => a + b, 0) / slice.length;
  }

  /**
   * Letter grade for the current network health based on the P→C delta.
   * Used in the startup banner and AI agent context.
   *
   * Thresholds are empirical from mainnet observation – adjust if you're
   * seeing different baseline values on your RPC provider.
   */
  networkHealthGrade(): HealthGrade {
    const ms = this.averageProcessedToConfirmedMs();
    if (ms < 1_400) return 'A';
    if (ms < 2_200) return 'B';
    if (ms < 3_500) return 'C';
    if (ms < 5_000) return 'D';
    return 'F';
  }

  /**
   * Estimate when the next Jito leader slot is.
   * Uses the cached slot-leaders list (refreshed every 100 slots via RPC).
   * Returns null when we cannot determine.
   */
  async getNextLeaderWindow(): Promise<LeaderWindow | null> {
    try {
      const current = this._currentSlot;
      if (
        this.slotLeaders.length === 0 ||
        current - this.leadersRefreshedAtSlot > 100
      ) {
        await this.refreshLeaderSchedule(current);
      }
      // On devnet/simulation we don't know which validators run Jito,
      // so just return the next slot as an approximation.
      return {
        nextLeaderSlot: current + 1,
        slotsAway: 1,
        leaderIdentity: this.slotLeaders[0] ?? 'unknown',
      };
    } catch {
      return null;
    }
  }

  // ── Private ──────────────────────────────────────────────────────────────

  private onSlotUpdate(event: SlotUpdateEvent): void {
    const { slot, status } = event;
    const now = Date.now();

    if (status === 'processed' || status === 'completed' || status === 'createdBank') {
      if (slot > this._currentSlot) {
        this._currentSlot = slot;
        this.processedTimes.set(slot, now);

        // Detect leader skips: if we jump by more than 1 slot, the slots
        // in between were never produced. On mainnet a skip of 1–2 is normal
        // (validator behind, brief fork). Gaps of 4+ usually mean the leader
        // for that 4-slot window actually skipped. We emit on gaps ≥ 2 to be
        // safe and let the lifecycle tracker decide what to do with it.
        if (this.lastProcessedSlot > 0 && slot - this.lastProcessedSlot > 1) {
          const skipped = slot - this.lastProcessedSlot - 1;
          this._skippedSlotCount += skipped;
          const ev: SkipEvent = {
            fromSlot: this.lastProcessedSlot + 1,
            toSlot: slot - 1,
            count: skipped,
          };
          logger.warn(
            `[SlotMonitor] Skip detected: slots ${ev.fromSlot}–${ev.toSlot} (${skipped} slot${skipped > 1 ? 's' : ''})`
          );
          this.emit('leaderSkip', ev);
        }
        this.lastProcessedSlot = slot;

        if (this.processedTimes.size > 500) {
          const oldest = Math.min(...this.processedTimes.keys());
          this.processedTimes.delete(oldest);
        }
      }
    } else if (status === 'confirmed' || status === 'optimisticConfirmation') {
      if (slot > this._confirmedSlot) {
        this._confirmedSlot = slot;
        this.confirmedTimes.set(slot, now);

        const processedAt = this.processedTimes.get(slot);
        if (processedAt) {
          const latency = now - processedAt;
          this.latencyBuffer.push(latency);
          if (this.latencyBuffer.length > 200) this.latencyBuffer.shift();
        }

        if (this.confirmedTimes.size > 500) {
          const oldest = Math.min(...this.confirmedTimes.keys());
          this.confirmedTimes.delete(oldest);
        }
      }
    } else if (status === 'finalized') {
      if (slot > this._finalizedSlot) {
        this._finalizedSlot = slot;
      }
    }
  }

  private async pollSlot(): Promise<void> {
    try {
      const slot = await this.connection.getSlot('processed');
      if (slot > this._currentSlot) {
        this._currentSlot = slot;
      }
      const confirmed = await this.connection.getSlot('confirmed');
      if (confirmed > this._confirmedSlot) {
        this._confirmedSlot = confirmed;
      }
    } catch (err) {
      logger.debug(`[SlotMonitor] Poll error: ${(err as Error).message}`);
    }
  }

  private async refreshLeaderSchedule(fromSlot: number): Promise<void> {
    try {
      // getSlotLeaders returns the next N leader identities
      const leaders = await this.connection.getSlotLeaders(fromSlot, 100);
      this.slotLeaders = leaders.map((pk) => pk.toBase58());
      this.leadersRefreshedAtSlot = fromSlot;
    } catch {
      // Non-fatal: we'll retry next time
    }
  }
}
