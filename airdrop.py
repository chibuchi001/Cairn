import urllib.request
import json

pubkey = "4YpJNepqStVWzMWaVtSyMd8uLh8yPKdfTwSQU7Skek5L"
rpc = "https://api.devnet.solana.com"

payload = json.dumps({
    "jsonrpc": "2.0",
    "id": 1,
    "method": "requestAirdrop",
    "params": [pubkey, 2_000_000_000]  # 2 SOL
}).encode()

req = urllib.request.Request(rpc, data=payload, headers={"Content-Type": "application/json"})
with urllib.request.urlopen(req, timeout=30) as resp:
    result = json.loads(resp.read())
    print("Airdrop result:", result)
