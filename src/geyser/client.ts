import { EventEmitter } from 'events';
import { ClientDuplexStream } from '@grpc/grpc-js';
import Client, {
  SubscribeRequest,
  SubscribeUpdate,
} from '@triton-one/yellowstone-grpc';
import { config, JITO_TIP_ACCOUNTS } from '../config';
import { logger } from '../utils/logger';

// ── Types re-exported for consumers ─────────────────────────────────────────
export type { SubscribeUpdate };

export interface SlotUpdateEvent {
  slot: number;
  parent?: number;
  /** One of: processed | confirmed | finalized | firstShredReceived | createdBank | dead */
  status: string;
}

export interface TransactionUpdateEvent {
  signature: string;
  slot: number;
  err: unknown | null;
  accounts: string[];
}

// ── GeyserClient ─────────────────────────────────────────────────────────────
/**
 * Thin wrapper around the Yellowstone gRPC client that:
 *  - Reconnects automatically with exponential back-off
 *  - Re-sends the subscription request after every reconnect
 *  - Emits typed events: "slot", "transaction", "error", "connected"
 *
 * Falls back to a no-op when GEYSER_ENDPOINT is not set (devnet / CI).
 */
export class GeyserClient extends EventEmitter {
  private client: Client | null = null;
  private stream: ClientDuplexStream<SubscribeRequest, SubscribeUpdate> | null = null;
  private reconnectAttempts = 0;
  private maxReconnectDelay = 30_000;
  private _connected = false;
  private destroyed = false;

  // Accounts to watch (wallet + tip accounts merged by callers)
  private watchedAccounts: string[] = [...JITO_TIP_ACCOUNTS];
  // Signatures to watch for lifecycle updates
  private watchedSignatures: Set<string> = new Set();

  get connected(): boolean {
    return this._connected;
  }

  async start(): Promise<void> {
    if (!config.geyserEndpoint) {
      logger.warn(
        '[Geyser] GEYSER_ENDPOINT not set – running without live stream (RPC fallback active)'
      );
      return;
    }
    await this.connect();
  }

  /** Add a wallet address so Geyser will forward its transactions. */
  watchAccount(address: string): void {
    if (!this.watchedAccounts.includes(address)) {
      this.watchedAccounts.push(address);
    }
  }

  /** Subscribe to lifecycle updates for a specific transaction signature. */
  watchSignature(signature: string): void {
    this.watchedSignatures.add(signature);
  }

  unWatchSignature(signature: string): void {
    this.watchedSignatures.delete(signature);
  }

  async stop(): Promise<void> {
    this.destroyed = true;
    this.stream?.cancel();
    this._connected = false;
  }

  // ── Internal ───────────────────────────────────────────────────────────────

  private async connect(): Promise<void> {
    if (this.destroyed) return;

    try {
      logger.info(
        `[Geyser] Connecting to ${config.geyserEndpoint} (attempt ${this.reconnectAttempts + 1})`
      );

      this.client = new Client(
        config.geyserEndpoint,
        config.geyserToken || undefined,
        {}
      );

      this.stream = await this.client.subscribe();

      this.stream.on('data', (data: SubscribeUpdate) => this.handleUpdate(data));
      this.stream.on('error', (err: Error) => {
        logger.error(`[Geyser] Stream error: ${err.message}`);
        this._connected = false;
        this.emit('error', err);
        if (!this.destroyed) this.scheduleReconnect();
      });
      this.stream.on('end', () => {
        logger.warn('[Geyser] Stream ended');
        this._connected = false;
        if (!this.destroyed) this.scheduleReconnect();
      });

      await this.sendSubscription();
      this._connected = true;
      this.reconnectAttempts = 0;
      this.emit('connected');
      logger.info('[Geyser] Connected and subscribed');
    } catch (err) {
      logger.error(`[Geyser] Connection failed: ${(err as Error).message}`);
      this.scheduleReconnect();
    }
  }

  private async sendSubscription(): Promise<void> {
    if (!this.stream) return;

    const request: SubscribeRequest = {
      // Receive every slot status update (processed / confirmed / finalized)
      slots: { '': {} },
      // Transactions from our watched accounts
      transactions: {
        stack: {
          vote: false,
          failed: true, // include failures for lifecycle tracking
          accountInclude: this.watchedAccounts,
          accountExclude: [],
          accountRequired: [],
        },
      },
      // Tip account balance changes (for oracle cross-check)
      accounts: {
        tips: {
          account: JITO_TIP_ACCOUNTS,
          owner: [],
          filters: [],
        },
      },
      blocks: {},
      blocksMeta: {},
      entry: {},
      accountsDataSlice: [],
    };

    await new Promise<void>((resolve, reject) => {
      this.stream!.write(request, (err: Error | null | undefined) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }

  private handleUpdate(data: SubscribeUpdate): void {
    // ── Slot update ─────────────────────────────────────────────────────────
    if (data.slot) {
      const slotEvent: SlotUpdateEvent = {
        slot: Number(data.slot.slot),
        parent: data.slot.parent != null ? Number(data.slot.parent) : undefined,
        status: this.mapSlotStatus(data.slot.status),
      };
      this.emit('slot', slotEvent);
      return;
    }

    // ── Transaction update ───────────────────────────────────────────────────
    if (data.transaction) {
      const tx = data.transaction.transaction;
      if (!tx) return;

      const meta = tx.meta;
      const sig = Buffer.from(tx.transaction?.signatures?.[0] ?? []).toString(
        'base64'
      );

      const txEvent: TransactionUpdateEvent = {
        signature: sig,
        slot: Number(data.transaction.slot),
        err: meta?.err ?? null,
        accounts:
          tx.transaction?.message?.accountKeys?.map((k: Buffer) =>
            Buffer.from(k).toString('base64')
          ) ?? [],
      };
      this.emit('transaction', txEvent);
    }
  }

  /** Normalise the protobuf slot-status number/string to a readable label. */
  private mapSlotStatus(status: unknown): string {
    // Yellowstone can send either a numeric enum or a string
    if (typeof status === 'string') return status.toLowerCase();
    const map: Record<number, string> = {
      0: 'processed',
      1: 'confirmed',
      2: 'finalized',
      3: 'firstShredReceived',
      4: 'completed',
      5: 'createdBank',
      6: 'dead',
      7: 'optimisticConfirmation',
    };
    return map[status as number] ?? 'unknown';
  }

  private scheduleReconnect(): void {
    const delay = Math.min(
      1000 * Math.pow(2, this.reconnectAttempts),
      this.maxReconnectDelay
    );
    this.reconnectAttempts++;
    logger.warn(`[Geyser] Reconnecting in ${delay}ms (attempt ${this.reconnectAttempts})`);
    setTimeout(() => this.connect(), delay);
  }
}
