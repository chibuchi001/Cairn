/**
 * Cairn – Main Orchestrator
 *
 * Sequence per bundle:
 *  1. Wait for a live slot from the stream (we don't submit blind)
 *  2. Check tip oracle freshness – warn if stale, use fallback values
 *  3. Fetch blockhash at "confirmed" commitment, right before signing
 *  4. Build memo transaction + submit as Jito bundle with dynamic tip
 *  5. Track lifecycle via Geyser events + RPC poll fallback
 *  6. On failure → AIAgent reasons about context → applies decision → retries
 *
 * Fault injection (FAULT_INJECTION=true):
 *  Bundle at FAULT_INJECTION_INDEX uses an artificially aged blockhash.
 *  This reliably triggers BlockhashNotFound, which exercises the full
 *  agent reasoning + autonomous refresh + resubmit path.
 */

import { Connection, Keypair } from '@solana/web3.js';
import bs58 from 'bs58';

import { config } from './config';
import { logger } from './utils/logger';

import { GeyserClient } from './geyser/client';
import { SlotMonitor, SkipEvent } from './geyser/slot-monitor';
import { TipOracle } from './jito/tip-oracle';
import { BundleSubmitter, BundleResult } from './jito/bundle-submitter';
import { LifecycleTracker } from './lifecycle/tracker';
import { classifyFailure } from './lifecycle/classifier';
import { AIAgent, AgentContext } from './agent';
import { TransactionBuilder, BlockhashInfo } from './transaction/builder';

const MAX_RETRY_ATTEMPTS = 4;
const POLL_INTERVAL_MS = 3_000;
const BUNDLE_INTERVAL_MS = 8_000;
// How long to wait for a live slot reading before giving up and proceeding
// with slot=0. In practice Geyser connects within 2 s; 12 s is generous.
const WARMUP_TIMEOUT_MS = 12_000;

// ─────────────────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' Cairn – Solana smart transaction stack');
  logger.info(`  network         : ${config.network}`);
  logger.info(`  simulation_mode : ${config.simulationMode}`);
  logger.info(`  bundle_count    : ${config.bundleCount}`);
  logger.info(`  fault_injection : ${config.faultInjection} (index ${config.faultInjectionIndex})`);
  logger.info('═══════════════════════════════════════════════════════');

  // ── Validate wallet ─────────────────────────────────────────────────────
  if (!config.privateKey) {
    logger.error('PRIVATE_KEY is not set in .env – cannot sign transactions');
    process.exit(1);
  }
  let payer: Keypair;
  try {
    payer = Keypair.fromSecretKey(bs58.decode(config.privateKey));
  } catch {
    logger.error('PRIVATE_KEY is not a valid base58-encoded secret key');
    process.exit(1);
  }
  logger.info(`  payer           : ${payer.publicKey.toBase58()}`);

  // ── RPC connection ────────────────────────────────────────────────────────
  const connection = new Connection(config.rpcUrl, {
    wsEndpoint: config.rpcWsUrl,
    commitment: 'confirmed',
  });

  // ── Check balance ─────────────────────────────────────────────────────────
  const balanceLamports = await connection.getBalance(payer.publicKey);
  logger.info(`  balance         : ${(balanceLamports / 1e9).toFixed(4)} SOL`);
  if (balanceLamports < 500_000) {
    logger.error('Insufficient balance – need at least 0.0005 SOL to cover fees and tips');
    process.exit(1);
  }

  // ── Infrastructure components ─────────────────────────────────────────────
  const geyser = new GeyserClient();
  const slotMonitor = new SlotMonitor(geyser, connection);
  const tipOracle = new TipOracle();
  const builder = new TransactionBuilder(connection);
  const submitter = new BundleSubmitter(connection);
  const tracker = new LifecycleTracker(geyser, connection);
  const agent = new AIAgent();

  // ── Start streaming services ──────────────────────────────────────────────
  geyser.watchAccount(payer.publicKey.toBase58());

  // Wire leader-skip events into the lifecycle tracker so in-flight bundles
  // can be classified correctly without waiting for a timeout.
  slotMonitor.on('leaderSkip', (ev: SkipEvent) => {
    logger.warn(
      `[Main] Leader skip detected (slots ${ev.fromSlot}–${ev.toSlot}) – ` +
        `any bundles targeting those slots are lost`
    );
    // Mark pending bundles that were submitted in that slot range as failed.
    // The AI agent will handle the retry decision.
    for (const entry of tracker.getAll()) {
      if (
        entry.status === 'submitted' &&
        entry.submittedSlot >= ev.fromSlot &&
        entry.submittedSlot <= ev.toSlot
      ) {
        tracker.update(entry.bundleId, {
          status: 'failed',
          failureType: 'leader_skip',
          failureReason: `Leader skipped slots ${ev.fromSlot}–${ev.toSlot}`,
        });
      }
    }
  });

  await Promise.all([
    geyser.start(),
    slotMonitor.start(),
    tipOracle.start(),
  ]);

  // ── Warmup: wait for a live slot before submitting ────────────────────────
  logger.info('[Main] Waiting for live slot signal...');
  let warmupElapsed = 0;
  while (slotMonitor.currentSlot === 0 && warmupElapsed < WARMUP_TIMEOUT_MS) {
    await sleep(200);
    warmupElapsed += 200;
  }

  if (slotMonitor.currentSlot === 0) {
    logger.warn('[Main] No slot from Geyser after warmup – proceeding anyway (RPC poll active)');
  }

  if (tipOracle.isStale()) {
    logger.warn('[Main] Tip oracle data is stale – using conservative fallback values');
  }

  const initialGrade = slotMonitor.networkHealthGrade();
  const initialDelta = slotMonitor.averageProcessedToConfirmedMs();
  const tipSnap = tipOracle.getSnapshot();

  logger.info('[Main] ── Startup health check ──────────────────────────────');
  logger.info(`[Main]   current slot       : ${slotMonitor.currentSlot}`);
  logger.info(`[Main]   network grade      : ${initialGrade}  (P→C delta ${initialDelta.toFixed(0)} ms)`);
  logger.info(`[Main]   tip P50 / P75 / P95: ${tipSnap?.p50 ?? '?'} / ${tipSnap?.p75 ?? '?'} / ${tipSnap?.p95 ?? '?'} lamports`);
  logger.info('[Main] ─────────────────────────────────────────────────────');

  // ── Demo loop ─────────────────────────────────────────────────────────────
  for (let i = 0; i < config.bundleCount; i++) {
    logger.info(`\n─── Bundle ${i + 1} / ${config.bundleCount} ───────────────────────`);

    const isFaultBundle = config.faultInjection && i === config.faultInjectionIndex;

    await submitBundleWithRetry({
      bundleIndex: i,
      isFaultBundle,
      payer,
      connection,
      builder,
      submitter,
      tracker,
      slotMonitor,
      tipOracle,
      agent,
    });

    if (i < config.bundleCount - 1) {
      logger.info(`[Main] Waiting ${BUNDLE_INTERVAL_MS}ms before next bundle...`);
      await sleep(BUNDLE_INTERVAL_MS);
    }
  }

  // ── Poll pending entries to completion ───────────────────────────────────
  logger.info('\n[Main] All bundles submitted. Polling for final lifecycle states...');
  const pollDeadline = Date.now() + 60_000;
  while (Date.now() < pollDeadline) {
    await tracker.pollPending();
    const pending = tracker
      .getAll()
      .filter((e) => e.status === 'submitted' || e.status === 'processed');
    if (pending.length === 0) break;
    logger.info(`[Main] ${pending.length} bundles still pending...`);
    await sleep(POLL_INTERVAL_MS);
  }

  // ── Final summary ─────────────────────────────────────────────────────────
  printSummary(tracker);

  await geyser.stop();
  slotMonitor.stop();
  tipOracle.stop();

  logger.info('\n[Main] Demo complete. Lifecycle log: logs/lifecycle.json');
}

// ─────────────────────────────────────────────────────────────────────────────

interface SubmitOptions {
  bundleIndex: number;
  isFaultBundle: boolean;
  payer: Keypair;
  connection: Connection;
  builder: TransactionBuilder;
  submitter: BundleSubmitter;
  tracker: LifecycleTracker;
  slotMonitor: SlotMonitor;
  tipOracle: TipOracle;
  agent: AIAgent;
}

async function submitBundleWithRetry(opts: SubmitOptions): Promise<void> {
  const {
    bundleIndex,
    isFaultBundle,
    payer,
    builder,
    submitter,
    tracker,
    slotMonitor,
    tipOracle,
    agent,
  } = opts;

  // Initial tip percentile
  let tipPercentile: 50 | 75 | 95 = 50;
  let attempt = 0;
  let retryOf: string | undefined;
  let blockhashInfo: BlockhashInfo | undefined;

  while (attempt < MAX_RETRY_ATTEMPTS) {
    attempt++;

    const currentSlot = slotMonitor.currentSlot || 0;

    // ── Fetch blockhash ─────────────────────────────────────────────────────
    if (!blockhashInfo || attempt > 1) {
      if (isFaultBundle && attempt === 1) {
        // ⚠ Intentionally aged blockhash for fault injection
        blockhashInfo = await builder.getAgedBlockhash(currentSlot);
      } else {
        blockhashInfo = await builder.getBlockhash(currentSlot);
      }
    }

    const blockhashAge = builder.blockhashAge(blockhashInfo, currentSlot);

    // ── Tip ─────────────────────────────────────────────────────────────────
    const tipLamports = tipOracle.getTip(tipPercentile);
    const tipSnap = tipOracle.getSnapshot();

    // ── Build transaction ───────────────────────────────────────────────────
    const message = `cairn bundle=${bundleIndex + 1} attempt=${attempt} ts=${Date.now()}`;  
    const tx = await builder.buildMemoTransaction(payer, message, blockhashInfo);

    // ── Submit ──────────────────────────────────────────────────────────────
    const leaderWindow = await slotMonitor.getNextLeaderWindow();
    let result: BundleResult;

    try {
      result = await submitter.submit({
        transactions: [tx],
        tipLamports,
        tipPercentile,
        payer,
      });
    } catch (err) {
      result = {
        bundleId: `err-${Date.now()}`,
        signatures: [],
        submittedAt: Date.now(),
        status: 'failed',
        jitoError: (err as Error).message,
      };
    }

    // ── Record lifecycle entry ──────────────────────────────────────────────
    const bundleId = result.bundleId;

    tracker.record({
      bundleId,
      attempt,
      submittedAt: result.submittedAt,
      submittedSlot: currentSlot,
      tipLamports,
      tipPercentile,
      blockhash: blockhashInfo.blockhash,
      blockhashSlot: blockhashInfo.fetchedAtSlot,
      status: result.status,
      signatures: result.signatures,
      retryOf,
      ...(result.jitoError
        ? (() => {
            const cf = classifyFailure(result.jitoError!);
            return { failureType: cf.type, failureReason: cf.detail };
          })()
        : {}),
    });

    // ── Handle immediate failure ────────────────────────────────────────────
    if (result.status === 'failed') {
      const { type: failureType, detail: failureReason } = classifyFailure(
        result.jitoError ?? 'unknown'
      );

      logger.warn(`[Main] Bundle ${bundleId} failed (attempt ${attempt}): ${failureType}`);

      if (attempt >= MAX_RETRY_ATTEMPTS) {
        logger.error(`[Main] Max retries reached for bundle ${bundleId} – aborting`);
        tracker.update(bundleId, { status: 'failed', failureType, failureReason });
        break;
      }

      // ── Ask the AI agent what to do ─────────────────────────────────────
      const networkDelta = slotMonitor.averageProcessedToConfirmedMs();

      const agentCtx: AgentContext = {
        bundleId,
        attempt,
        failureType,
        failureReason,
        currentSlot,
        blockhashAge,
        blockhashMaxAge: 150,
        blockhashExpired: failureType === 'blockhash_expired' || blockhashAge >= 150,
        currentTipLamports: tipLamports,
        currentTipPercentile: tipPercentile,
        tipP50: tipSnap?.p50 ?? tipLamports,
        tipP75: tipSnap?.p75 ?? tipLamports,
        tipP95: tipSnap?.p95 ?? tipLamports,
        processedToConfirmedDeltaMs: networkDelta,
        recentBundleSuccessRate: tracker.recentSuccessRate(),
        slotsToNextJitoLeader: leaderWindow?.slotsAway ?? null,
      };

      const decision = await agent.decide(agentCtx);

      // Record agent's reasoning in the lifecycle log
      tracker.update(bundleId, {
        agentReasoning: decision.reasoning,
        agentDecision: decision,
      });

      if (decision.action === 'abort') {
        logger.warn(`[Main] Agent decided to abort bundle ${bundleId}`);
        break;
      }

      if (decision.action === 'hold' && decision.holdSlots > 0) {
        logger.info(
          `[Main] Agent holding for ${decision.holdSlots} slots (~${decision.holdSlots * 400}ms)`
        );
        await sleep(decision.holdSlots * 400);
      }

      // Apply tip update for next attempt
      tipPercentile = decision.newTipPercentile;

      // Force blockhash refresh if agent says so
      if (decision.refreshBlockhash) {
        blockhashInfo = undefined; // will be re-fetched at top of loop
      }

      retryOf = bundleId;
      logger.info(
        `[Main] Retrying with tip=${decision.newTipPercentile}th pct, refreshBlockhash=${decision.refreshBlockhash}`
      );
      continue; // next attempt
    }

    // ── Wait for lifecycle progression (non-blocking) ────────────────────
    logger.info(`[Main] Bundle ${bundleId} submitted successfully. Tracking...`);
    await waitForCommitment(tracker, bundleId, 'confirmed', 25_000);
    break; // success path – move on to next bundle
  }
}

// ─────────────────────────────────────────────────────────────────────────────

async function waitForCommitment(
  tracker: LifecycleTracker,
  bundleId: string,
  target: 'processed' | 'confirmed' | 'finalized',
  timeoutMs: number
): Promise<void> {
  const COMMITMENT_ORDER = ['submitted', 'processed', 'confirmed', 'finalized'];
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    await tracker.pollPending();
    const entry = tracker.get(bundleId);
    if (!entry) break;
    if (entry.status === 'failed') {
      logger.warn(`[Main] Bundle ${bundleId} failed during commitment tracking`);
      break;
    }
    if (
      COMMITMENT_ORDER.indexOf(entry.status) >=
      COMMITMENT_ORDER.indexOf(target)
    ) {
      logger.info(
        `[Main] Bundle ${bundleId} reached '${entry.status}' ` +
          (entry.confirmedSlot ? `at slot ${entry.confirmedSlot}` : '')
      );
      break;
    }
    await sleep(POLL_INTERVAL_MS);
  }
}

// ─────────────────────────────────────────────────────────────────────────────

function printSummary(tracker: LifecycleTracker): void {
  const all = tracker.getAll();
  const finalized = all.filter((e) => e.status === 'finalized').length;
  const confirmed = all.filter((e) => e.status === 'confirmed').length;
  const processed = all.filter((e) => e.status === 'processed').length;
  const failed = all.filter((e) => e.status === 'failed').length;
  const pending = all.filter(
    (e) => e.status === 'submitted' || e.status === 'pending'
  ).length;

  const deltas = all
    .filter((e) => e.latencyProcessedToConfirmed != null)
    .map((e) => e.latencyProcessedToConfirmed!);
  const avgDeltaMs =
    deltas.length > 0
      ? deltas.reduce((a, b) => a + b, 0) / deltas.length
      : 0;

  const aiDecisions = all.filter((e) => e.agentDecision != null).length;
  const failureBreakdown = all
    .filter((e) => e.failureType)
    .reduce<Record<string, number>>((acc, e) => {
      const k = e.failureType!;
      acc[k] = (acc[k] ?? 0) + 1;
      return acc;
    }, {});

  logger.info('\n═══ LIFECYCLE SUMMARY ════════════════════════════════════');
  logger.info(`  Total submitted          : ${all.length}`);
  logger.info(`  Finalized                : ${finalized}`);
  logger.info(`  Confirmed                : ${confirmed}`);
  logger.info(`  Processed                : ${processed}`);
  logger.info(`  Failed                   : ${failed}`);
  logger.info(`  Still pending            : ${pending}`);
  logger.info(`  AI agent invocations     : ${aiDecisions}`);
  if (Object.keys(failureBreakdown).length > 0) {
    logger.info(`  Failure breakdown        : ${JSON.stringify(failureBreakdown)}`);
  }
  if (avgDeltaMs > 0) {
    const grade =
      avgDeltaMs < 1400 ? 'A' :
      avgDeltaMs < 2200 ? 'B' :
      avgDeltaMs < 3500 ? 'C' :
      avgDeltaMs < 5000 ? 'D' : 'F';
    logger.info(
      `  Avg P→C latency          : ${avgDeltaMs.toFixed(0)} ms  (grade ${grade})`
    );
  }
  logger.info('  Lifecycle log            : logs/lifecycle.json');
  logger.info('══════════════════════════════════════════════════════════\n');
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

// ─────────────────────────────────────────────────────────────────────────────

main().catch((err) => {
  logger.error('Unhandled error in main:', err);
  process.exit(1);
});
