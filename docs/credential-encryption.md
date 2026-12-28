# Credential encryption (SaaS mode)

> Self-hosted users can skip this section. If you run OpenDrip on your own machine, your API keys live in `config.json` and never leave your infrastructure.

When running as a SaaS with user API keys stored in a database, OpenDrip uses **envelope encryption** to protect credentials at rest. Even if your database is fully compromised, an attacker cannot use the API keys without also obtaining your encryption key — which never touches the database.

## How it works

Encryption uses two layers of keys:

```
KEK (Key Encryption Key)
 └── lives only in your workers' environment variables
 └── used to encrypt/decrypt DEKs

    DEK (Data Encryption Key)
     └── a fresh random key generated per credential
     └── stored encrypted (by the KEK) in the database

        Credential (api_key / api_secret / passphrase)
         └── stored encrypted (by the DEK) in the database
```

When a worker needs a user's API key to place a buy order:
1. It fetches the encrypted credential + its encrypted DEK from the database.
2. It decrypts the DEK in memory using the KEK.
3. It decrypts the credential in memory using the DEK.
4. It uses the plaintext key to authenticate with the exchange.
5. Both keys are discarded when the task finishes. Nothing is written back.

## Why two layers instead of one master key?

With a single master key, rotating it means re-encrypting every credential in the database — a potentially slow, high-risk migration at scale.

With envelope encryption:
- **Rotating the KEK** only re-encrypts the DEKs — small blobs that take milliseconds each. The actual credentials are never touched.
- **If one user's DEK leaks**, only that user's credentials are exposed. Every other user's data is unaffected, because each credential has its own unique DEK.

## Setup

**1. Generate a key:**
```bash
python -m opendrip.crypto.credentials generate
# outputs: gAAAAAB... (your KEK)
```

**2. Set environment variables on your workers:**
```bash
CREDENTIALS_KEK_V1=gAAAAAB...         # your generated key
CREDENTIALS_ACTIVE_KEK_VERSION=v1     # which version encrypts new data
```

**3. Encrypt credentials before storing in the database:**
```python
from opendrip.crypto.credentials import encrypt
encrypted_api_key = encrypt("user_plaintext_api_key")
# store this in the database, e.g.: env:v1:gAAAAAB...:gAAAAAB...
```

Workers decrypt automatically when building exchange connections. No other code changes are needed.

## Rotating the KEK (zero downtime)

**Step 1 — Introduce the new key alongside the old one:**
```bash
CREDENTIALS_KEK_V1=<old_key>         # keep the old key
CREDENTIALS_KEK_V2=<new_key>         # add the new key
CREDENTIALS_ACTIVE_KEK_VERSION=v2    # new credentials use v2
```
Deploy workers. They can now decrypt both v1 and v2 credentials. Users see nothing.

**Step 2 — Re-encrypt all v1 DEKs with v2 (migration script):**

Workers stay fully live during this. Each row is migrated atomically. Only the tiny DEK blobs change — the actual encrypted credentials are untouched.

**Step 3 — Remove the old key:**
```bash
# Remove CREDENTIALS_KEK_V1 from workers, redeploy.
```
Done. v1 is fully retired.

## What lives where

| Data | Location | Encrypted? |
|---|---|---|
| User's API key | Database | Yes (with DEK) |
| DEK for that key | Database | Yes (with KEK) |
| KEK | Workers env only | Never stored |

The KEK never touches the database. The plaintext API key never touches disk.
