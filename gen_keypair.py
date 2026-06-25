from solders.keypair import Keypair
import base58

kp = Keypair()
secret = bytes(kp)
print("PRIVATE_KEY=" + base58.b58encode(secret).decode())
print("PUBKEY=" + str(kp.pubkey()))
