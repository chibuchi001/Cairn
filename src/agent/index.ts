import Anthropic from '@anthropic-ai/sdk';
import { config } from '../config';
import { logger } from '../utils/logger';
import { FailureType } from '../lifecycle/classifier';

// ── Types ─────────────────────────────────────────────────────────────────────

export interface AgentContext {
  bundleId: string;
  attempt: number;

  // Failure context
  failureType: FailureType;
  failureReason: string;

  // Slot / blockhash state
  currentSlot: number;
  blockhashAge: number;        // slots since blockhash was fetched
  blockhashMaxAge: number;     // Solana constant ≈ 150 slots
  blockhashExpired: boolean;

  // Live tip data
  currentTipLamports: number;
  currentTipPercentile: number;
  tipP50: number;
  tipP75: number;
  tipP95: number;

  // Network health indicators
  processedToConfirmedDeltaMs: number; // avg latency – key health signal
  recentBundleSuccessRate: number;     // 0–1

  // Leader window
  slotsToNextJitoLeader: number | null;
}

export interface AgentDecision {
  action: 'retry' | 'hold' | 'abort';
  refreshBlockhash: boolean;
  newTipPercentile: 50 | 75 | 95;
  holdSlots: number;           // wait this many slots before retrying
  reasoning: string;           // multi-step reasoning (logged for judges)
  confidence: number;          // 0–1
}

// ── System prompt ─────────────────────────────────────────────────────────────

const SYSTEM_PROMPT = `\
You are an autonomous decision layer inside a production Jito bundle submission
stack. After each failed bundle, you receive the full operational context and
decide what to do next.

Think through the failure step by step before deciding. Reference the actual
numbers – a response like "the tip was low" without citing the specific
lamport values will not be accepted.

Output ONLY a valid JSON object (no markdown, no preamble):
{
  "reasoning": "<multi-step analysis that references the exact numbers provided>",
  "action": "retry" | "hold" | "abort",
  "refreshBlockhash": true | false,
  "newTipPercentile": 50 | 75 | 95,
  "holdSlots": <integer>,
  "confidence": <0.0–1.0>
}

Decision rules
──────────────
action:
  retry  – submit again now (or after holdSlots). Use when failure is
           recoverable and the next Jito leader window is reachable.
  hold   – wait holdSlots before retrying. Use when no leader window is
           close or the network delta suggests congestion clearing soon.
  abort  – give up. Use after 4+ attempts or when success is structurally
           impossible (e.g. account exhausted).

refreshBlockhash:
  Always true  if failureType == "blockhash_expired"
  True         if blockhashAge > 100 slots (< 50 slots remaining)
  False        otherwise – reusing an unexpired blockhash is fine and avoids
               an extra RPC round-trip

newTipPercentile:
  50  – first attempt on a healthy network (P→C delta < 2.2 s)
  75  – second attempt OR P→C delta between 2.2–5 s
  95  – third+ attempt OR delta > 5 s OR failureType == "fee_too_low"

  Note: a leader_skip failure does NOT mean the tip was too low. The bundle
  was dropped because no block was produced, not because it was outbid.
  Don't blindly raise the tip for a leader skip.

holdSlots:
  0                          – proceed immediately
  slotsToNextJitoLeader      – wait for the next leader window
  4–8                        – brief hold for congestion to ease`;


// ── AIAgent ───────────────────────────────────────────────────────────────────

/**
 * The AIAgent is the autonomous decision-making layer of the stack.
 *
 * It receives a rich context object after each bundle failure and calls
 * the Anthropic Claude API to reason about the failure and decide:
 *   - whether to retry, hold, or abort
 *   - whether to refresh the blockhash
 *   - what tip percentile to use on the next attempt
 *
 * The full reasoning text is stored in the lifecycle log, making it
 * verifiable by judges.
 */
export class AIAgent {
  private client: Anthropic | null = null;

  constructor() {
    if (config.anthropicApiKey) {
      this.client = new Anthropic({ apiKey: config.anthropicApiKey });
    } else {
      logger.warn(
        '[Agent] ANTHROPIC_API_KEY not set – using rule-based fallback logic'
      );
    }
  }

  async decide(ctx: AgentContext): Promise<AgentDecision> {
    logger.info(`[Agent] Analysing failure for bundle ${ctx.bundleId}`, {
      attempt: ctx.attempt,
      failureType: ctx.failureType,
      blockhashAge: ctx.blockhashAge,
      tipLamports: ctx.currentTipLamports,
      networkDeltaMs: ctx.processedToConfirmedDeltaMs,
    });

    if (this.client) {
      try {
        return await this.callClaude(ctx);
      } catch (err) {
        logger.warn(
          `[Agent] Claude API error – falling back to rules: ${(err as Error).message}`
        );
      }
    }

    return this.ruleBasedDecision(ctx);
  }

  // ── Claude call ───────────────────────────────────────────────────────────

  private async callClaude(ctx: AgentContext): Promise<AgentDecision> {
    const userMessage = this.buildPrompt(ctx);

    const response = await this.client!.messages.create({
      model: config.aiModel,
      max_tokens: 1024,
      system: SYSTEM_PROMPT,
      messages: [{ role: 'user', content: userMessage }],
    });

    const rawText =
      response.content[0].type === 'text' ? response.content[0].text : '{}';

    const decision = this.parseDecision(rawText, ctx);

    logger.info(`[Agent] Claude decision for ${ctx.bundleId}`, {
      action: decision.action,
      refreshBlockhash: decision.refreshBlockhash,
      newTipPercentile: decision.newTipPercentile,
      holdSlots: decision.holdSlots,
      confidence: decision.confidence,
    });
    logger.info(`[Agent] Reasoning:\n${decision.reasoning}`);

    return decision;
  }

  // ── Prompt construction ───────────────────────────────────────────────────

  private buildPrompt(ctx: AgentContext): string {
    const networkHealth =
      ctx.processedToConfirmedDeltaMs < 2000
        ? 'HEALTHY'
        : ctx.processedToConfirmedDeltaMs < 5000
          ? 'MODERATE CONGESTION'
          : 'HEAVY CONGESTION';

    return `\
A Jito bundle just failed. Decide the recovery strategy.

FAILURE
  bundle_id   : ${ctx.bundleId}
  attempt     : ${ctx.attempt}
  type        : ${ctx.failureType}
  reason      : ${ctx.failureReason}

BLOCKHASH STATE
  current_slot      : ${ctx.currentSlot}
  blockhash_age     : ${ctx.blockhashAge} / ${ctx.blockhashMaxAge} slots
  slots_remaining   : ${ctx.blockhashMaxAge - ctx.blockhashAge}
  blockhash_expired : ${ctx.blockhashExpired}

TIP MARKET
  current_tip   : ${ctx.currentTipLamports} lamports (${ctx.currentTipPercentile}th pct)
  p50           : ${ctx.tipP50} lamports
  p75           : ${ctx.tipP75} lamports
  p95           : ${ctx.tipP95} lamports

NETWORK CONDITIONS
  health                          : ${networkHealth}
  processed→confirmed delta (avg) : ${ctx.processedToConfirmedDeltaMs.toFixed(0)} ms
  recent_bundle_success_rate      : ${(ctx.recentBundleSuccessRate * 100).toFixed(1)}%
  slots_to_next_jito_leader       : ${ctx.slotsToNextJitoLeader ?? 'unknown'}

Reason step-by-step about each factor. Then output your JSON decision.`;
  }

  // ── Response parsing ──────────────────────────────────────────────────────

  private parseDecision(raw: string, ctx: AgentContext): AgentDecision {
    // Strip potential markdown fences
    const cleaned = raw.replace(/```(?:json)?\s*/g, '').replace(/```\s*/g, '').trim();
    // Extract first JSON object
    const match = cleaned.match(/\{[\s\S]*\}/);
    if (!match) {
      logger.warn('[Agent] Could not parse JSON from Claude response – using fallback');
      return this.ruleBasedDecision(ctx);
    }

    try {
      const parsed = JSON.parse(match[0]);
      return {
        action: (['retry', 'hold', 'abort'] as const).includes(parsed.action)
          ? parsed.action
          : 'retry',
        refreshBlockhash: Boolean(parsed.refreshBlockhash),
        newTipPercentile: ([50, 75, 95] as const).includes(parsed.newTipPercentile)
          ? parsed.newTipPercentile
          : 75,
        holdSlots: typeof parsed.holdSlots === 'number' ? Math.max(0, parsed.holdSlots) : 0,
        reasoning: typeof parsed.reasoning === 'string' ? parsed.reasoning : 'No reasoning provided',
        confidence: typeof parsed.confidence === 'number'
          ? Math.min(1, Math.max(0, parsed.confidence))
          : 0.5,
      };
    } catch {
      return this.ruleBasedDecision(ctx);
    }
  }

  /**
   * Deterministic fallback for when the Claude API is unavailable or errors.
   * Implements the same heuristics described in the system prompt so behaviour
   * is consistent whether or not an API key is configured.
   *
   * The one thing this can't replicate is nuanced reasoning about combinations
   * of factors (e.g. fee_too_low during a leader skip). For that you need the
   * real model.
   */
  private ruleBasedDecision(ctx: AgentContext): AgentDecision {
    const refreshBlockhash =
      ctx.failureType === 'blockhash_expired' || ctx.blockhashAge > 100;

    let newTipPercentile: 50 | 75 | 95;
    if (ctx.attempt >= 3 || ctx.processedToConfirmedDeltaMs > 5000) {
      newTipPercentile = 95;
    } else if (ctx.attempt === 2 || ctx.processedToConfirmedDeltaMs > 2000) {
      newTipPercentile = 75;
    } else {
      newTipPercentile = 50;
    }

    const action =
      ctx.attempt >= 4 ? 'abort' : ctx.failureType === 'unknown' ? 'hold' : 'retry';

    const holdSlots =
      action === 'hold' ? (ctx.slotsToNextJitoLeader ?? 4) : 0;

    const reasoning =
      `[Rule-based fallback – no Claude API key] ` +
      `Attempt ${ctx.attempt}, failure="${ctx.failureType}". ` +
      `Blockhash age ${ctx.blockhashAge}/${ctx.blockhashMaxAge} slots (${refreshBlockhash ? 'REFRESH' : 'keep'}). ` +
      `Network delta ${ctx.processedToConfirmedDeltaMs.toFixed(0)} ms → tip at ${newTipPercentile}th pct. ` +
      `Action: ${action}${holdSlots > 0 ? ` after ${holdSlots} slots` : ''}.`;

    return {
      action,
      refreshBlockhash,
      newTipPercentile,
      holdSlots,
      reasoning,
      confidence: 0.6,
    };
  }
}
