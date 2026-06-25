from __future__ import annotations
import os
from dataclasses import dataclass
from typing import List
from dotenv import load_dotenv

load_dotenv()


@dataclass
class Config:
    network: str = ""
    rpc_url: str = ""
    rpc_ws_url: str = ""
    private_key: str = ""
    geyser_endpoint: str = ""
    geyser_token: str = ""
    jito_block_engine_url: str = ""
    jito_tip_stream_url: str = ""
    anthropic_api_key: str = ""
    ai_model: str = ""
    bundle_count: int = 12
    fault_injection: bool = False
    fault_injection_index: int = 4
    simulation_mode: bool = True
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        self.network = os.getenv("NETWORK", "devnet")
        self.rpc_url = os.getenv("RPC_URL", "https://api.devnet.solana.com")
        self.rpc_ws_url = os.getenv("RPC_WS_URL", "wss://api.devnet.solana.com")
        self.private_key = os.getenv("PRIVATE_KEY", "")
        self.geyser_endpoint = os.getenv("GEYSER_ENDPOINT", "")
        self.geyser_token = os.getenv("GEYSER_TOKEN", "")
        self.jito_block_engine_url = os.getenv(
            "JITO_BLOCK_ENGINE_URL", "https://mainnet.block-engine.jito.wtf"
        )
        self.jito_tip_stream_url = os.getenv(
            "JITO_TIP_STREAM_URL",
            "wss://bundles-api-rest.jito.wtf/api/v1/bundles/tip_stream",
        )
        self.anthropic_api_key = os.getenv("ANTHROPIC_API_KEY", "")
        self.ai_model = os.getenv("AI_MODEL", "claude-3-5-sonnet-20241022")
        self.bundle_count = int(os.getenv("BUNDLE_COUNT", "12"))
        self.fault_injection = os.getenv("FAULT_INJECTION", "false").lower() == "true"
        self.fault_injection_index = int(os.getenv("FAULT_INJECTION_INDEX", "4"))
        self.simulation_mode = os.getenv("SIMULATION_MODE", "true").lower() == "true"
        self.log_level = os.getenv("LOG_LEVEL", "INFO")


config = Config()

# Jito enforces a minimum tip of 1000 lamports – below this the bundle is
# silently dropped by the block engine with no error, which is hard to debug.
JITO_MIN_TIP_LAMPORTS: int = 1_000

JITO_TIP_ACCOUNTS: List[str] = [
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zcaozgViWG",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
]

MEMO_PROGRAM_ID = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
COMPUTE_BUDGET_PROGRAM_ID = "ComputeBudget111111111111111111111111111111"
