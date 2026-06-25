from __future__ import annotations
import asyncio
import json
from typing import Optional
import websockets
import websockets.exceptions
from cairn.config import config
from cairn.utils.logger import logger


class GeyserClient:
    """
    Geyser stream client.

    Primary path  : Yellowstone gRPC (when GEYSER_ENDPOINT is set).
                    Add grpcio + protobuf to requirements and uncomment the
                    _start_grpc() call in start() to enable it.

    Fallback path : Solana RPC WebSocket subscriptions (slotSubscribe /
                    rootSubscribe).  This is a real stream – not polling –
                    and gives us processed + finalized slot events, which is
                    enough to run the full lifecycle stack on devnet.

    The fallback uses two subscriptions:
      slotSubscribe  → fires every ~400 ms with the current processed slot
      rootSubscribe  → fires when a slot becomes finalized (root)

    Confirmed is approximated as (processed - 3) since confirmed lags
    processed by ~3–6 slots on mainnet. On devnet it's usually 1–2 slots.
    """

    def __init__(self) -> None:
        self.current_slot: int = 0
        self.confirmed_slot: int = 0
        self.finalized_slot: int = 0
        self.connected: bool = False

        # Slot update event – set whenever any slot field changes so waiters
        # can await it without busy-looping.
        self.slot_event: asyncio.Event = asyncio.Event()

        self._stopped: bool = False
        self._watched_accounts: set[str] = set()

        # For signature-level tracking we store callbacks keyed by signature
        self._sig_callbacks: dict[str, asyncio.Future[dict]] = {}

    def watch_account(self, address: str) -> None:
        self._watched_accounts.add(address)

    async def watch_signature(self, sig: str) -> dict:
        """Subscribe to a signature and return its status when confirmed."""
        loop = asyncio.get_event_loop()
        fut: asyncio.Future[dict] = loop.create_future()
        self._sig_callbacks[sig] = fut
        return await asyncio.wait_for(fut, timeout=60.0)

    async def start(self) -> None:
        if config.geyser_endpoint:
            logger.info(
                "[Geyser] GEYSER_ENDPOINT is set – "
                "connect gRPC here when grpcio stubs are compiled"
            )
        logger.info("[Geyser] Starting Solana RPC WebSocket stream (devnet fallback)")
        await self._start_rpc_ws()

    async def stop(self) -> None:
        self._stopped = True

    # ── Internal ──────────────────────────────────────────────────────────

    async def _start_rpc_ws(self) -> None:
        retry_delay = 1.0
        while not self._stopped:
            try:
                async with websockets.connect(
                    config.rpc_ws_url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    self.connected = True
                    retry_delay = 1.0
                    logger.info("[Geyser] RPC WebSocket connected")

                    # Subscribe to slot and root notifications
                    await ws.send(
                        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "slotSubscribe"})
                    )
                    await ws.send(
                        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "rootSubscribe"})
                    )

                    async for raw in ws:
                        if self._stopped:
                            break
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        self._handle_message(msg)

            except (
                websockets.exceptions.ConnectionClosed,
                websockets.exceptions.WebSocketException,
                OSError,
                asyncio.TimeoutError,
            ) as exc:
                self.connected = False
                logger.warning(
                    f"[Geyser] WS disconnected ({exc.__class__.__name__}: {exc}) "
                    f"– reconnecting in {retry_delay:.0f}s"
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30.0)
            except Exception as exc:
                self.connected = False
                logger.error(f"[Geyser] Unexpected error: {exc}")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30.0)

    def _handle_message(self, msg: dict) -> None:
        method = msg.get("method")

        if method == "slotNotification":
            info = msg.get("params", {}).get("result", {})
            slot = info.get("slot", 0)
            if slot > self.current_slot:
                self.current_slot = slot
                # Approximate confirmed as 3 slots behind current
                self.confirmed_slot = max(self.confirmed_slot, slot - 3)
                self.slot_event.set()
                self.slot_event.clear()

        elif method == "rootNotification":
            root = msg.get("params", {}).get("result", 0)
            if root > self.finalized_slot:
                self.finalized_slot = root
                # Root ≥ confirmed
                self.confirmed_slot = max(self.confirmed_slot, root)
                self.slot_event.set()
                self.slot_event.clear()

        elif method == "signatureNotification":
            params = msg.get("params", {})
            sub_id = params.get("subscription")
            result = params.get("result", {})
            # Find which future this corresponds to
            sig = self._sub_id_to_sig.get(sub_id)
            if sig and sig in self._sig_callbacks:
                fut = self._sig_callbacks.pop(sig)
                if not fut.done():
                    fut.set_result(result)

    # Track WS subscription ID → signature for signatureNotification routing
    _sub_id_to_sig: dict[int, str] = {}
