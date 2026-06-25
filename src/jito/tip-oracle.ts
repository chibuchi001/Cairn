import WebSocket from 'ws';
import axios from 'axios';
import { config } from '../config';
import { logger } from '../utils/logger';

export interface TipSnapshot {
  p25: number;
  p50: number;
  p75: number;
  p95: number;
  p99: number;
  ema50: number;
  sampledAt: number;
}

// Jito enforces a minimum tip of 1000 lamports. Sending less results in the
// bundle being silently rejected by the block engine without an error message –
// which is incredibly confusing to debug. Always enforce this floor.
const JITO_MIN_TIP_LAMPORTS = 1_000;

// If the tip stream hasn't sent a new message in 15 s we treat the data as
// stale. The WS feed typically publishes every ~1 s; silence usually means
// the connection is hung rather than low activity.
const STALE_THRESHOLD_MS = 15_000;

/**
 * TipOracle keeps a live view of the Jito tip market.
 *
 * Primary:  Jito tip-stream WebSocket (wss://bundles-api-rest.jito.wtf/...)
 * Fallback: tip_floor REST endpoint, polled every 5 s
 *
 * The WS feed sends arrays of one object. During periods of very low bundle
 * activity the stream can go quiet for 30+ seconds – that's why we have the
 * REST fallback. Don't rely on the WS alone.
 */
export class TipOracle {
  private ws: WebSocket | null = null;
  private latest: TipSnapshot | null = null;
  private reconnectDelay = 1_000;
  private maxReconnectDelay = 30_000;
  private stopped = false;
  private pollTimer: ReturnType<typeof setInterval> | null = null;

  async start(): Promise<void> {
    this.connectWs();
    // Also start REST polling as a redundant fallback
    this.pollTimer = setInterval(() => this.pollRest(), 5_000);
    // Seed immediately
    await this.pollRest();
  }

  stop(): void {
    this.stopped = true;
    this.ws?.terminate();
    if (this.pollTimer) clearInterval(this.pollTimer);
  }

  /**
   * Returns the tip in lamports at the requested percentile, with the Jito
   * minimum floor enforced. Use P50 for normal conditions, P75 after one
   * failure, P95 when the network is struggling or you've already retried twice.
   */
  getTip(percentile: 50 | 75 | 90 | 95): number {
    let raw: number;
    if (!this.latest) {
      // Conservative defaults when we haven't heard from the tip feed yet.
      // These are roughly representative of quiet mainnet periods.
      const fallbacks: Record<number, number> = {
        50: 1_000,
        75: 5_000,
        90: 10_000,
        95: 50_000,
      };
      raw = fallbacks[percentile] ?? 1_000;
    } else {
      const snap = this.latest;
      if (percentile === 50) raw = snap.p50;
      else if (percentile === 75) raw = snap.p75;
      else if (percentile === 90) raw = snap.p95;
      else raw = snap.p99;
    }
    return Math.max(JITO_MIN_TIP_LAMPORTS, raw);
  }

  getSnapshot(): TipSnapshot | null {
    return this.latest;
  }

  /**
   * Returns true if we haven't received a tip update recently enough to trust
   * the data. The caller should log a warning and consider using conservative
   * defaults if this is true.
   */
  isStale(): boolean {
    if (!this.latest) return true;
    return Date.now() - this.latest.sampledAt > STALE_THRESHOLD_MS;
  }

  // ── WebSocket feed ────────────────────────────────────────────────────────

  private connectWs(): void {
    if (this.stopped) return;

    try {
      this.ws = new WebSocket(config.jitoTipStreamUrl);

      this.ws.on('open', () => {
        this.reconnectAttempts = 0;
        this.reconnectDelay = 1_000;
        logger.info('[TipOracle] WebSocket connected to Jito tip stream');
      });

      this.ws.on('message', (raw: WebSocket.RawData) => {
        try {
          const msgs: TipStreamMessage[] = JSON.parse(raw.toString());
          if (Array.isArray(msgs) && msgs.length > 0) {
            const m = msgs[0];
            this.latest = {
              p25: this.toLamports(m.landed_tips_25th_percentile),
              p50: this.toLamports(m.landed_tips_50th_percentile),
              p75: this.toLamports(m.landed_tips_75th_percentile),
              p95: this.toLamports(m.landed_tips_95th_percentile),
              p99: this.toLamports(m.landed_tips_99th_percentile),
              ema50: this.toLamports(m.ema_landed_tips_50th_percentile),
              sampledAt: Date.now(),
            };
            logger.debug('[TipOracle] Snapshot updated', {
              p50: this.latest.p50,
              p75: this.latest.p75,
              p95: this.latest.p95,
            });
          }
        } catch {
          // malformed JSON from the stream – happens occasionally, just ignore
        }
      });

      this.ws.on('error', (err) => {
        logger.warn(`[TipOracle] WS error: ${err.message}`);
      });

      this.ws.on('close', () => {
        if (!this.stopped) {
          const delay = Math.min(this.reconnectDelay * 2, this.maxReconnectDelay);
          this.reconnectDelay = delay;
          logger.warn(`[TipOracle] WS closed – reconnecting in ${delay}ms`);
          setTimeout(() => this.connectWs(), delay);
        }
      });
    } catch (err) {
      logger.warn(`[TipOracle] WS init failed: ${(err as Error).message}`);
    }
  }

  // ── REST fallback ─────────────────────────────────────────────────────────

  private async pollRest(): Promise<void> {
    try {
      const url = 'https://bundles.jito.wtf/api/v1/bundles/tip_floor';
      const { data } = await axios.get<TipFloorResponse[]>(url, {
        timeout: 5_000,
      });
      if (!Array.isArray(data) || data.length === 0) return;
      const d = data[0];

      // Only update if WS hasn't provided a more recent snapshot
      if (!this.latest || Date.now() - this.latest.sampledAt > 4_000) {
        this.latest = {
          p25: this.toLamports(d.landed_tips_25th_percentile),
          p50: this.toLamports(d.landed_tips_50th_percentile),
          p75: this.toLamports(d.landed_tips_75th_percentile),
          p95: this.toLamports(d.landed_tips_95th_percentile),
          p99: this.toLamports(d.landed_tips_99th_percentile),
          ema50: this.toLamports(d.ema_landed_tips_50th_percentile),
          sampledAt: Date.now(),
        };
        logger.debug('[TipOracle] Updated via REST fallback', this.latest);
      }
    } catch {
      // Non-fatal – we'll try again in 5 s
    }
  }

  /** SOL → lamports (the API values are in SOL floating-point) */
  private toLamports(sol: number): number {
    if (!sol || isNaN(sol)) return 1_000;
    return Math.ceil(sol * 1_000_000_000);
  }
}

// ── Wire types ────────────────────────────────────────────────────────────────

interface TipStreamMessage {
  time: string;
  landed_tips_25th_percentile: number;
  landed_tips_50th_percentile: number;
  landed_tips_75th_percentile: number;
  landed_tips_95th_percentile: number;
  landed_tips_99th_percentile: number;
  ema_landed_tips_50th_percentile: number;
}

interface TipFloorResponse {
  time: string;
  landed_tips_25th_percentile: number;
  landed_tips_50th_percentile: number;
  landed_tips_75th_percentile: number;
  landed_tips_95th_percentile: number;
  landed_tips_99th_percentile: number;
  ema_landed_tips_50th_percentile: number;
}
