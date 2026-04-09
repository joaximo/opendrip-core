"""
Envelope encryption for exchange API credentials in SaaS deployments.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
CONCEPT: WHY ENVELOPE ENCRYPTION?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Envelope encryption uses two layers of keys:

  ┌─────────────────────────────────────────────────────────────────┐
  │  Key Encryption Key (KEK)                                       │
  │  • A master key YOU own, stored only as an environment variable │
  │  • Never written to the database                                │
  │  • Used only to encrypt and decrypt DEKs                        │
  └──────────────────────────┬──────────────────────────────────────┘
                             │ encrypts / decrypts
                             ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  Data Encryption Key (DEK)                                      │
  │  • A fresh random key generated for each individual credential  │
  │  • Stored encrypted (by the KEK) in the database                │
  │  • Used only to encrypt and decrypt the credential itself       │
  └──────────────────────────┬──────────────────────────────────────┘
                             │ encrypts / decrypts
                             ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  Credential (api_key / api_secret / passphrase)                 │
  │  • The actual exchange API key, stored encrypted in the DB      │
  └─────────────────────────────────────────────────────────────────┘

When a worker needs to use a credential:
  1. Fetch the encrypted credential and its encrypted DEK from the DB.
  2. Decrypt the DEK in memory using the KEK.
  3. Decrypt the credential in memory using the DEK.
  4. Use the plaintext credential to authenticate with the exchange.
  5. Both keys are discarded when the task ends. Nothing is written back.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
WHY THIS IS BETTER THAN A SINGLE MASTER KEY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

With a single master key:
  • Rotating the key means re-encrypting EVERY credential in the DB.
  • If the key leaks, ALL users' credentials are exposed at once.

With envelope encryption:
  • Rotating the KEK means re-encrypting only the DEKs — small blobs,
    not the credentials themselves. Much faster.
  • If one user's DEK leaks, only that user's credentials are exposed.
    Every other user's DEK (and credentials) remain protected.
  • The KEK never touches the database. An attacker who reads the DB
    only gets encrypted DEKs and encrypted credentials — useless without
    the KEK, which lives only in your workers' environment.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STORAGE FORMAT
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Each encrypted credential field stored in the database is a single
self-contained string with four colon-separated parts:

  env:{kek_version}:{encrypted_dek}:{encrypted_credential}

  env           — prefix that identifies the envelope format
  kek_version   — which KEK was used (e.g. "v1", "v2")
  encrypted_dek — the DEK encrypted with that KEK (Fernet base64url)
  encrypted_credential — the credential encrypted with the DEK

Example:
  env:v1:gAAAAABn...(DEK ciphertext)...:gAAAAABn...(credential ciphertext)...

Fernet output is base64url, which never contains ':', so the colon
separator is unambiguous and splitting on ':' with maxsplit=3 is safe.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELF-HOSTED MODE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

If no CREDENTIALS_KEK_* environment variables are set, encrypt() and
decrypt() are no-ops — credentials pass through unchanged. This is the
default for self-hosted users who trust their own infrastructure and
store their API keys in config.json directly.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ENVIRONMENT VARIABLES (SaaS mode)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  CREDENTIALS_KEK_V1=<fernet_key>        # First key version
  CREDENTIALS_KEK_V2=<fernet_key>        # Added when rotating
  CREDENTIALS_ACTIVE_KEK_VERSION=v1      # Which version encrypts new data

Generate a key:
  python -m opendrip.crypto.credentials generate

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ROTATING THE KEK (zero-downtime procedure)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  Step 1 — Generate a new key and add it alongside the old one:
           CREDENTIALS_KEK_V1=<old_key>   # keep this
           CREDENTIALS_KEK_V2=<new_key>   # add this
           CREDENTIALS_ACTIVE_KEK_VERSION=v2
           Deploy workers. They can now decrypt v1 and v2 credentials.
           New credentials will be encrypted with v2. No downtime.

  Step 2 — Run the migration script to re-encrypt all v1 DEKs with v2.
           Workers stay live during this. Each row migrates atomically.
           (Only the small DEK blobs change — credentials are untouched.)

  Step 3 — Remove CREDENTIALS_KEK_V1 from workers. Deploy.
           v1 is fully retired. All credentials are now under v2.
"""

import os
import re
import sys

from cryptography.fernet import Fernet, InvalidToken


# ---------------------------------------------------------------------------
# Module-level KEK cache
#
# KEKs are loaded once per worker process from environment variables.
# They never change at runtime — a deploy is required to add or remove
# a KEK version. Caching avoids repeated env var lookups on every task.
# ---------------------------------------------------------------------------

# Populated on first call to _load_keks(). None means "not yet loaded".
_kek_cache: dict[str, Fernet] | None = None

# Sentinel that distinguishes "not yet loaded" from "loaded and confirmed absent".
# Using None as the sentinel would break the cache when no active version is set:
# the guard `if _active_version_cache is not None` would skip the cache and re-read
# the environment variable on every call.
_ACTIVE_VERSION_UNSET = object()
_active_version_cache: object = _ACTIVE_VERSION_UNSET


def _load_keks() -> dict[str, Fernet]:
    """Load all CREDENTIALS_KEK_V* environment variables into a version map.

    Pattern: CREDENTIALS_KEK_V1, CREDENTIALS_KEK_V2, ... (case-insensitive).
    Versions are normalised to lowercase ("V1" → "v1").

    Returns an empty dict in self-hosted mode (no KEK variables are set).
    Raises ValueError if a variable is present but contains an invalid key.
    Cached after first call — env vars do not change during a process lifetime.
    """
    global _kek_cache
    if _kek_cache is not None:
        return _kek_cache

    keks: dict[str, Fernet] = {}
    pattern = re.compile(r"^CREDENTIALS_KEK_(V\d+)$", re.IGNORECASE)

    for env_key, env_value in os.environ.items():
        match = pattern.match(env_key)
        if not match:
            continue
        if not env_value.strip():
            # Variable is set but empty — skip silently.
            continue

        version = match.group(1).lower()  # "V1" → "v1"
        try:
            keks[version] = Fernet(env_value.strip().encode())
        except Exception as exc:
            raise ValueError(
                f"Environment variable {env_key} contains an invalid Fernet key: {exc}. "
                "Generate a valid one with: python -m opendrip.crypto.credentials generate"
            ) from exc

    _kek_cache = keks
    return _kek_cache


def _get_active_version() -> str | None:
    """Return the active KEK version string (e.g. 'v1'), or None if not set.

    Reads CREDENTIALS_ACTIVE_KEK_VERSION and normalises to lowercase.
    Cached after first call — including the None case (no active version set),
    so the environment is never read more than once per process lifetime.
    """
    global _active_version_cache
    if _active_version_cache is not _ACTIVE_VERSION_UNSET:
        return _active_version_cache  # type: ignore[return-value]

    raw = os.environ.get("CREDENTIALS_ACTIVE_KEK_VERSION", "").strip()
    _active_version_cache = raw.lower() if raw else None
    return _active_version_cache  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def encrypt(plaintext: str) -> str:
    """Encrypt a credential using envelope encryption.

    How it works:
      1. Generates a fresh random DEK (Data Encryption Key) for this
         credential only. Each credential gets its own DEK — if one
         ever leaks, the others are unaffected.
      2. Encrypts the credential with the DEK (inner layer).
      3. Encrypts the DEK with the active KEK (outer layer).
      4. Returns a single self-contained string that bundles the KEK
         version, the encrypted DEK, and the encrypted credential.

    In self-hosted mode (no CREDENTIALS_KEK_* variables set), returns
    the plaintext unchanged — no encryption is performed.

    Raises ValueError if:
      - KEKs are configured but CREDENTIALS_ACTIVE_KEK_VERSION is missing.
      - CREDENTIALS_ACTIVE_KEK_VERSION refers to a version not in the env.
    """
    keks = _load_keks()

    # Self-hosted mode: no KEKs configured, credentials are stored as-is.
    if not keks:
        return plaintext

    # Validate that we know which KEK version to use for new encryptions.
    active_version = _get_active_version()
    if not active_version:
        raise ValueError(
            "CREDENTIALS_KEK_* variables are set but CREDENTIALS_ACTIVE_KEK_VERSION "
            "is missing. Set it to the version to use for new encryptions "
            "(e.g. CREDENTIALS_ACTIVE_KEK_VERSION=v1)."
        )
    if active_version not in keks:
        raise ValueError(
            f"CREDENTIALS_ACTIVE_KEK_VERSION='{active_version}' does not match any "
            f"loaded KEK version. Available: {sorted(keks.keys())}. "
            "Check that CREDENTIALS_KEK_{VERSION} is set for the active version."
        )

    kek = keks[active_version]

    # --- Inner layer: encrypt the credential with a fresh DEK ---
    #
    # A new Fernet key is generated for this credential specifically.
    # Using per-credential DEKs (rather than per-user) means that if one
    # credential's DEK is ever exposed, the others remain protected.
    dek_bytes = Fernet.generate_key()
    dek = Fernet(dek_bytes)
    encrypted_credential = dek.encrypt(plaintext.encode()).decode()

    # --- Outer layer: encrypt the DEK with the KEK ---
    #
    # After this call, dek_bytes is the only copy of the raw DEK. It will
    # be garbage-collected when this function returns. The encrypted form is
    # what gets stored — the raw DEK never touches persistent storage.
    encrypted_dek = kek.encrypt(dek_bytes).decode()

    # Bundle everything into a single storable string.
    # Format: env:{version}:{encrypted_dek}:{encrypted_credential}
    # Fernet output is base64url (no ':'), so splitting on ':' is safe.
    return f"env:{active_version}:{encrypted_dek}:{encrypted_credential}"


def decrypt(ciphertext: str) -> str:
    """Decrypt an envelope-encrypted credential.

    How it works:
      1. Reads the KEK version from the envelope prefix.
      2. Decrypts the DEK using the corresponding KEK (outer layer).
      3. Decrypts the credential using the DEK (inner layer).
      4. Returns the plaintext. Both keys are discarded immediately.

    In self-hosted mode (no KEKs configured and no envelope prefix), returns
    the value unchanged — it is treated as plaintext.

    Raises ValueError if:
      - The envelope format is malformed or corrupted.
      - The credential's KEK version is not loaded (e.g. key was removed
        before migration completed — restore the old KEK and re-migrate).
      - Decryption fails (wrong key or corrupted data).
    """
    keks = _load_keks()

    # Self-hosted mode: value has no envelope prefix, pass through unchanged.
    if not keks and not ciphertext.startswith("env:"):
        return ciphertext

    # In SaaS mode, an unencrypted value is a configuration error.
    # This prevents plaintext credentials from silently passing through
    # when encryption is expected.
    if not ciphertext.startswith("env:"):
        raise ValueError(
            "Credential is not in envelope format ('env:...'). "
            "In SaaS mode all credentials must be encrypted before storage. "
            "Encrypt this value with encrypt() before writing it to the database."
        )

    # Parse the four-part envelope: env:{version}:{encrypted_dek}:{encrypted_credential}
    # maxsplit=3 ensures the credential itself (which may theoretically contain
    # ':' in future formats) is captured as one piece.
    parts = ciphertext.split(":", 3)
    if len(parts) != 4:
        raise ValueError(
            f"Malformed credential envelope: expected 4 colon-separated parts, "
            f"got {len(parts)}. The stored value may be corrupted."
        )
    _, version, encrypted_dek, encrypted_credential = parts

    # Look up the KEK for this credential's version.
    if version not in keks:
        raise ValueError(
            f"Credential was encrypted with KEK version '{version}', which is not "
            f"currently loaded. Available versions: {sorted(keks.keys())}. "
            "If you removed a KEK before completing migration, restore it and "
            "re-run the migration script before removing it again."
        )

    kek = keks[version]

    # --- Outer layer: decrypt the DEK with the KEK ---
    try:
        dek_bytes = kek.decrypt(encrypted_dek.encode())
    except InvalidToken as exc:
        raise ValueError(
            f"Failed to decrypt the DEK using KEK version '{version}'. "
            "The key may be incorrect or the stored DEK is corrupted."
        ) from exc

    # --- Inner layer: decrypt the credential with the DEK ---
    #
    # dek_bytes is used here and immediately goes out of scope.
    # It is never stored, logged, or returned.
    dek = Fernet(dek_bytes)
    try:
        return dek.decrypt(encrypted_credential.encode()).decode()
    except InvalidToken as exc:
        raise ValueError(
            "Failed to decrypt the credential with its DEK. "
            "The stored credential data may be corrupted."
        ) from exc


def generate_kek() -> str:
    """Generate a new Fernet key suitable for use as a KEK.

    Run once and store the output securely (Docker secret, K8s secret,
    environment variable manager). Never commit this value to source control.

    Usage:
        python -m opendrip.crypto.credentials generate
    """
    return Fernet.generate_key().decode()


# ---------------------------------------------------------------------------
# CLI helper
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "generate":
        print(generate_kek())
    else:
        print("Usage: python -m opendrip.crypto.credentials generate")
        sys.exit(1)
