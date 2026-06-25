# Cairn – Architecture

## System Overview

The stack is composed of five independent layers that communicate through typed events and shared state:

```
┌──────────────────────────────────────────────────────────────────────┐
│ LAYER 1 – NETWORK OBSERVATION                                         │
│                                                                        │
│  Yellowstone gRPC (Geyser)          Jito Tip Stream WebSocket          │
│  ───────────────────────            ──────────────────────────         │
│  • slot events (all statuses)       • real-time P25/P50/P75/P95       │
│  • transaction events               • REST fallback every 5 s         │
│  • tip account balance updates      • reconnection with back-off       │
│  • exponential reconnection                                            │
│  • backpressure via gRPC flow ctrl                                     │
└─────────────────────┬──────────────────────────────┬─────────────────┘
                      │ slot events                    │ tip percentiles
┌─────────────────────▼──────────────────┐ ┌──────────▼─────────────────┐
│ LAYER 2 – STATE DERIVATION              │ │ TipOracle                   │
│                                          │ │ • getSnapshot()             │
│  SlotMonitor                             │ │ • getTip(percentile)        │
│  • currentSlot / confirmedSlot           │ └─────────────┬──────────────┘
│  • rolling processedToConfirmed avg      │               │
│  • leader schedule (RPC cache)           │               │
│  • getNextLeaderWindow()                 │               │
└─────────────────────┬────────────────────┘               │
                      │                                     │
┌─────────────────────▼─────────────────────────────────────▼───────────┐
│ LAYER 3 – TRANSACTION CONSTRUCTION                                      │
│                                                                          │
│  TransactionBuilder                                                      │
│  • getBlockhash("confirmed") — always confirmed, always fresh           │
│  • buildMemoTransaction() — payload with ComputeBudget instruction      │
│  • buildSelfTransfer() — devnet no-op payload                           │
│  • getAgedBlockhash() — fault injection helper                          │
│  • blockhashAge() — slots since fetch                                   │
└─────────────────────────────────────────┬───────────────────────────────┘
                                          │ signed transactions
┌─────────────────────────────────────────▼───────────────────────────────┐
│ LAYER 4 – BUNDLE SUBMISSION                                               │
│                                                                            │
│  BundleSubmitter                                                           │
│  • Appends tip instruction as LAST transaction (Jito convention)          │
│  • sendBundle → Jito Block Engine (JSON-RPC)                              │
│  • Simulation mode: regular RPC submit for devnet testing                  │
│  • waitForLanding() polls getBundleStatuses()                              │
│  • Returns bundleId + initial status                                       │
└─────────────────────────────────────────┬───────────────────────────────┘
                                          │ bundleId + signatures
┌─────────────────────────────────────────▼───────────────────────────────┐
│ LAYER 5 – LIFECYCLE TRACKING & FAILURE HANDLING                          │
│                                                                            │
│  LifecycleTracker                   classifyFailure()                     │
│  • Per-bundle state machine         • BlockhashNotFound → expired         │
│  • Geyser transaction events        • InsufficientFunds → fee_too_low     │
│  • Geyser slot events               • BundleSimulationFailed → bundle     │
│  • RPC pollPending() fallback       • leader skip patterns → leader_skip  │
│  • Persists to lifecycle.json       • etc.                                │
│                                                                            │
│  AIAgent (Claude)                                                          │
│  • Receives AgentContext (failure + network + tip + blockhash state)      │
│  • Calls Claude API with structured prompt requiring step-by-step reason  │
│  • Returns AgentDecision: action/refreshBlockhash/newTip/holdSlots        │
│  • Full reasoning text recorded in lifecycle log                           │
│  • Rule-based fallback when API key absent                                │
└─────────────────────────────────────────────────────────────────────────┘
```

## Data Flow – Happy Path

```
1. SlotMonitor.currentSlot = 312_456_789
2. TipOracle.getTip(50) = 1_500 lamports
3. Builder.getBlockhash("confirmed")
     → blockhash = "GHmE...", fetchedAtSlot = 312_456_789
4. Builder.buildMemoTransaction(payer, message, blockhashInfo)
     → signed Transaction
5. BundleSubmitter.submit({tx, tipLamports: 1500, tipPercentile: 50, payer})
     → adds tip transfer to tip_account_3
     → serialises both txs to base58
     → POST /api/v1/bundles {method: "sendBundle"}
     → bundleId = "4xHq..."
6. LifecycleTracker.record({bundleId, status: "submitted", ...})
7. Geyser emits transaction event for sig
     → tracker.update(bundleId, {status: "processed", processedSlot: 312_456_792})
8. Geyser emits slot "confirmed" at slot 312_456_798
     → tracker.update(bundleId, {status: "confirmed", confirmedSlot: 312_456_798})
     → latencyProcessedToConfirmed = 2_050 ms   ← network health signal
9. Geyser emits slot "finalized" at slot 312_456_830
     → tracker.update(bundleId, {status: "finalized", finalizedSlot: 312_456_830})
```

## Data Flow – Fault Injection (Blockhash Expiry)

```
1. Builder.getAgedBlockhash()
     → fetches real blockhash but records fetchedAtSlot = currentSlot - 151
     → blockhashAge = 151 slots (expired)
2. BundleSubmitter.submit(...)
     → Jito rejects: BlockhashNotFound
     → result.status = "failed", jitoError = "BlockhashNotFound ..."
3. classifyFailure("BlockhashNotFound")
     → failureType = "blockhash_expired"
4. AIAgent.decide({
       failureType: "blockhash_expired",
       blockhashAge: 151, blockhashMaxAge: 150, blockhashExpired: true,
       currentTipLamports: 1500, tipP75: 5000,
       processedToConfirmedDeltaMs: 2100,
       ...
   })
   Claude reasons:
     "The blockhash is 151 slots old, 1 slot past the 150-slot expiry window.
      refreshBlockhash must be true. The network delta is 2100 ms — moderate
      health. The tip was at P50 (1500 lamports); bumping to P75 (5000) on
      the retry is appropriate given this is a second attempt. Action: retry."
   Returns:
     { action: "retry", refreshBlockhash: true, newTipPercentile: 75, ... }
5. tracker.update(bundleId, {agentReasoning: "...", agentDecision: {...}})
6. Builder.getBlockhash("confirmed")  ← fresh blockhash
   TipOracle.getTip(75) = 5_000 lamports
7. Bundle resubmitted → lands successfully
```

## Failure Handling Strategy

| Failure Type | Detection | Agent Default Action |
|-------------|-----------|---------------------|
| `blockhash_expired` | `BlockhashNotFound` in error | Retry with fresh blockhash + P75 tip |
| `fee_too_low` | `InsufficientFundsForFee` | Retry with P95 tip |
| `compute_exceeded` | `ComputationalBudgetExceeded` | Retry with higher compute limit |
| `bundle_failure` | Jito bundle rejected | Retry if attempt < 4; abort otherwise |
| `leader_skip` | Slot completed without block | Retry targeting next leader window; keep same tip |
| `fork_drop` | No confirmed_at after long wait | Retry with fresh blockhash |
| `unknown` | None of the above | Hold 4 slots then retry |

## Infrastructure Decisions

**Commitment level for blockhash:** `confirmed` — never `finalized`.  
Reason: finalized is ~13 s behind tip, consuming 20% of the 60-second validity window before signing.

**Tip instruction position:** Last transaction in bundle.  
Reason: Jito convention ensures tip is only charged if preceding transactions succeed simulation.

**Stream vs polling:** Geyser stream is primary; RPC polling is fallback.  
The `LifecycleTracker` wires both: stream events update state in real-time, and `pollPending()` catches anything the stream misses during reconnects.

**Reconnection strategy:** Exponential back-off with 30-second cap.  
Both `GeyserClient` and `TipOracle` implement this independently. Neither has a retry limit.

**Backpressure:** gRPC write callbacks are awaited.  
If the stream's write buffer fills (slow network), subscription re-sends block until the buffer drains, preventing out-of-order subscription requests.
