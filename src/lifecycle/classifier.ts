/**
 * Maps raw Solana / Jito error messages and codes to a canonical FailureType.
 * This classification drives the AI agent's reasoning and is recorded in logs.
 */

export type FailureType =
  | 'blockhash_expired'   // BlockhashNotFound / Blockhash not found
  | 'fee_too_low'         // InsufficientFundsForFee or tip below floor
  | 'compute_exceeded'    // ComputationalBudgetExceeded
  | 'bundle_failure'      // Jito bundle rejected / landed with error
  | 'leader_skip'         // Leader skipped their slot
  | 'fork_drop'           // Block was produced on a minority fork
  | 'simulation_failure'  // Transaction would fail on-chain
  | 'unknown';

export interface ClassifiedFailure {
  type: FailureType;
  detail: string;
}

// ── Pattern tables ────────────────────────────────────────────────────────────

const BLOCKHASH_PATTERNS = [
  /blockhash not found/i,
  /BlockhashNotFound/,
  /block hash not found/i,
  /Transaction .* is not valid/i,
  /expired/i,
];

const FEE_PATTERNS = [
  /InsufficientFundsForFee/,
  /insufficient funds for fee/i,
  /insufficient lamports/i,
  /tip.*too low/i,
  /below.*minimum.*tip/i,
];

const COMPUTE_PATTERNS = [
  /ComputationalBudgetExceeded/,
  /compute.*exceeded/i,
  /exceeded.*compute/i,
];

const BUNDLE_PATTERNS = [
  /bundle.*failed/i,
  /bundle.*rejected/i,
  /BundleSimulationFailed/,
  /too many concurrent bundle submissions/i,
];

const LEADER_SKIP_PATTERNS = [
  /leader.*skip/i,
  /slot.*skipped/i,
  /no leader.*slot/i,
];

const FORK_PATTERNS = [
  /fork/i,
  /not confirmed/i,
  /slot was cleaned up/i,
];

const SIM_PATTERNS = [
  /Transaction simulation failed/i,
  /simulation failed/i,
  /would fail/i,
];

export function classifyFailure(
  error: string | Error | unknown
): ClassifiedFailure {
  const msg =
    error instanceof Error
      ? error.message
      : typeof error === 'string'
        ? error
        : JSON.stringify(error);

  for (const p of BLOCKHASH_PATTERNS) {
    if (p.test(msg)) return { type: 'blockhash_expired', detail: msg };
  }
  for (const p of FEE_PATTERNS) {
    if (p.test(msg)) return { type: 'fee_too_low', detail: msg };
  }
  for (const p of COMPUTE_PATTERNS) {
    if (p.test(msg)) return { type: 'compute_exceeded', detail: msg };
  }
  for (const p of BUNDLE_PATTERNS) {
    if (p.test(msg)) return { type: 'bundle_failure', detail: msg };
  }
  for (const p of LEADER_SKIP_PATTERNS) {
    if (p.test(msg)) return { type: 'leader_skip', detail: msg };
  }
  for (const p of FORK_PATTERNS) {
    if (p.test(msg)) return { type: 'fork_drop', detail: msg };
  }
  for (const p of SIM_PATTERNS) {
    if (p.test(msg)) return { type: 'simulation_failure', detail: msg };
  }

  return { type: 'unknown', detail: msg };
}
