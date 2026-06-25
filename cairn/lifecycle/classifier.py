from __future__ import annotations
import re
from typing import Literal

FailureType = Literal[
    "blockhash_expired",
    "fee_too_low",
    "compute_exceeded",
    "bundle_failure",
    "leader_skip",
    "fork_drop",
    "simulation_failure",
    "unknown",
]


_PATTERNS: list[tuple[list[str], FailureType]] = [
    (
        [
            r"blockhash not found",
            r"BlockhashNotFound",
            r"block hash not found",
            r"Transaction.*is not valid",
            r"expired",
        ],
        "blockhash_expired",
    ),
    (
        [
            r"InsufficientFundsForFee",
            r"insufficient funds for fee",
            r"insufficient lamports",
            r"tip.*too low",
            r"below.*minimum.*tip",
        ],
        "fee_too_low",
    ),
    (
        [r"ComputationalBudgetExceeded", r"compute.*exceeded", r"exceeded.*compute"],
        "compute_exceeded",
    ),
    (
        [
            r"bundle.*failed",
            r"bundle.*rejected",
            r"BundleSimulationFailed",
            r"too many concurrent",
        ],
        "bundle_failure",
    ),
    (
        [r"leader.*skip", r"slot.*skipped", r"no leader.*slot"],
        "leader_skip",
    ),
    (
        [r"fork", r"not confirmed", r"slot was cleaned up"],
        "fork_drop",
    ),
    (
        [r"Transaction simulation failed", r"simulation failed", r"would fail"],
        "simulation_failure",
    ),
]

# Pre-compile
_COMPILED: list[tuple[list[re.Pattern], FailureType]] = [
    ([re.compile(p, re.IGNORECASE) for p in pats], ftype)
    for pats, ftype in _PATTERNS
]


def classify_failure(error: object) -> tuple[FailureType, str]:
    """
    Maps a raw error to a canonical (FailureType, detail) pair.

    Handles strings, exceptions, and dicts (RPC error objects).
    """
    if isinstance(error, Exception):
        msg = str(error)
    elif isinstance(error, dict):
        msg = error.get("message", str(error))
    elif isinstance(error, str):
        msg = error
    else:
        msg = str(error)

    for patterns, ftype in _COMPILED:
        if any(p.search(msg) for p in patterns):
            return ftype, msg

    return "unknown", msg
