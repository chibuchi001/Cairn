from __future__ import annotations
import json
import re
from dataclasses import dataclass
from typing import Literal, Optional
import anthropic
from cairn.config import config
from cairn.lifecycle.classifier import FailureType
from cairn.utils.logger import logger

Action = Literal["retry", "hold", "abort"]
TipPercentile = Literal[50, 75, 95]


@dataclass
class AgentContext:
    bundle_id: str
    attempt: int
    failure_type: FailureType
    failure_reason: str
    current_slot: int
    blockhash_age: int
    blockhash_max_age: int
    blockhash_expired: bool
    current_tip_lamports: int
    current_tip_percentile: int
    tip_p50: int
    tip_p75: int
    tip_p95: int
    processed_to_confirmed_delta_ms: float
    recent_bundle_success_rate: float
    slots_to_next_jito_leader: Optional[int]


@dataclass
class AgentDecision:
    action: Action
    refresh_blockhash: bool
    new_tip_percentile: TipPercentile
    hold_slots: int
    reasoning: str
    confidence: float


_SYSTEM = """\
You are an autonomous decision layer inside a Solana Jito bundle submission
stack. After each failed bundle you receive full operational context and must
decide the recovery strategy.

Think step by step. Reference the actual numbers – vague answers won't do.

Output ONLY valid JSON (no markdown):
{
  "reasoning": "<multi-step analysis citing the exact numbers>",
  "action": "retry" | "hold" | "abort",
  "refresh_blockhash": true | false,
  "new_tip_percentile": 50 | 75 | 95,
  "hold_slots": <integer>,
  "confidence": <0.0–1.0>
}

Rules
─────
action:
  retry – resubmit now (or after hold_slots). Use when failure is recoverable.
  hold  – wait hold_slots before retrying. Use when no leader window is close.
  abort – give up. Use after 4+ attempts or unrecoverable error.

refresh_blockhash:
  Always true  when failure_type == "blockhash_expired"
  True         when blockhash_age > 100 slots
  False        otherwise (reusing an unexpired blockhash saves an RPC call)

new_tip_percentile:
  50 – first attempt on a healthy network (delta < 2.2 s)
  75 – second attempt OR delta 2.2–5 s
  95 – third+ attempt OR delta > 5 s OR failure_type == "fee_too_low"
  Note: leader_skip ≠ fee too low. Don't raise tip for a skip.

hold_slots: 0 = immediate retry; otherwise wait ~400 ms * hold_slots."""


class AIAgent:
    """
    Autonomous retry decision engine powered by Claude.

    Falls back to rule-based logic when no API key is configured.
    The full reasoning text is stored in the lifecycle log.
    """

    def __init__(self) -> None:
        if config.anthropic_api_key:
            self._client = anthropic.Anthropic(api_key=config.anthropic_api_key)
        else:
            self._client = None
            logger.warning(
                "[Agent] ANTHROPIC_API_KEY not set – rule-based fallback active"
            )

    async def decide(self, ctx: AgentContext) -> AgentDecision:
        logger.info(
            f"[Agent] Analysing {ctx.bundle_id} "
            f"(attempt={ctx.attempt}, type={ctx.failure_type})"
        )
        if self._client:
            try:
                return self._call_claude(ctx)
            except Exception as exc:
                logger.warning(f"[Agent] Claude error – using rules: {exc}")
        return self._rules(ctx)

    # ── Claude call ───────────────────────────────────────────────────────

    def _call_claude(self, ctx: AgentContext) -> AgentDecision:
        prompt = self._build_prompt(ctx)
        msg = self._client.messages.create(  # type: ignore[union-attr]
            model=config.ai_model,
            max_tokens=1024,
            system=_SYSTEM,
            messages=[{"role": "user", "content": prompt}],
        )
        raw = msg.content[0].text if msg.content else "{}"
        decision = self._parse(raw, ctx)
        logger.info(f"[Agent] Decision: {decision.action} | conf={decision.confidence}")
        logger.info(f"[Agent] Reasoning:\n{decision.reasoning}")
        return decision

    def _build_prompt(self, ctx: AgentContext) -> str:
        health = (
            "HEALTHY"
            if ctx.processed_to_confirmed_delta_ms < 2200
            else "MODERATE" if ctx.processed_to_confirmed_delta_ms < 5000
            else "CONGESTED"
        )
        return (
            f"Bundle failed. Decide the recovery strategy.\n\n"
            f"FAILURE\n"
            f"  bundle_id  : {ctx.bundle_id}\n"
            f"  attempt    : {ctx.attempt}\n"
            f"  type       : {ctx.failure_type}\n"
            f"  reason     : {ctx.failure_reason}\n\n"
            f"BLOCKHASH\n"
            f"  age        : {ctx.blockhash_age} / {ctx.blockhash_max_age} slots\n"
            f"  remaining  : {ctx.blockhash_max_age - ctx.blockhash_age} slots\n"
            f"  expired    : {ctx.blockhash_expired}\n\n"
            f"TIP MARKET\n"
            f"  current    : {ctx.current_tip_lamports} lam ({ctx.current_tip_percentile}th pct)\n"
            f"  p50        : {ctx.tip_p50} lam\n"
            f"  p75        : {ctx.tip_p75} lam\n"
            f"  p95        : {ctx.tip_p95} lam\n\n"
            f"NETWORK  {health}\n"
            f"  P→C delta  : {ctx.processed_to_confirmed_delta_ms:.0f} ms\n"
            f"  success rt : {ctx.recent_bundle_success_rate * 100:.1f}%\n"
            f"  next leader: {ctx.slots_to_next_jito_leader or 'unknown'} slots\n"
        )

    def _parse(self, raw: str, ctx: AgentContext) -> AgentDecision:
        cleaned = re.sub(r"```(?:json)?\s*", "", raw).strip().rstrip("`").strip()
        m = re.search(r"\{[\s\S]*\}", cleaned)
        if not m:
            return self._rules(ctx)
        try:
            d = json.loads(m.group())
            action = d.get("action", "retry")
            if action not in ("retry", "hold", "abort"):
                action = "retry"
            pct = d.get("new_tip_percentile", 75)
            if pct not in (50, 75, 95):
                pct = 75
            return AgentDecision(
                action=action,
                refresh_blockhash=bool(d.get("refresh_blockhash", True)),
                new_tip_percentile=pct,
                hold_slots=max(0, int(d.get("hold_slots", 0))),
                reasoning=str(d.get("reasoning", "No reasoning provided")),
                confidence=float(min(1.0, max(0.0, d.get("confidence", 0.5)))),
            )
        except (json.JSONDecodeError, ValueError):
            return self._rules(ctx)

    # ── Rule-based fallback ───────────────────────────────────────────────

    def _rules(self, ctx: AgentContext) -> AgentDecision:
        refresh = ctx.failure_type == "blockhash_expired" or ctx.blockhash_age > 100

        if ctx.attempt >= 3 or ctx.processed_to_confirmed_delta_ms > 5000:
            pct: TipPercentile = 95
        elif ctx.attempt == 2 or ctx.processed_to_confirmed_delta_ms > 2200:
            pct = 75
        else:
            pct = 50

        if ctx.attempt >= 4:
            action: Action = "abort"
        elif ctx.failure_type == "unknown":
            action = "hold"
        else:
            action = "retry"

        hold = (ctx.slots_to_next_jito_leader or 4) if action == "hold" else 0

        reasoning = (
            f"[Rule-based] attempt={ctx.attempt}, type={ctx.failure_type}. "
            f"Blockhash {ctx.blockhash_age}/{ctx.blockhash_max_age} slots "
            f"({'REFRESH' if refresh else 'keep'}). "
            f"Network delta {ctx.processed_to_confirmed_delta_ms:.0f} ms → "
            f"tip {pct}th pct. Action: {action}"
            + (f" after {hold} slots" if hold else "") + "."
        )
        return AgentDecision(
            action=action,
            refresh_blockhash=refresh,
            new_tip_percentile=pct,
            hold_slots=hold,
            reasoning=reasoning,
            confidence=0.6,
        )
