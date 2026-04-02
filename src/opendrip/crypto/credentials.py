"""Fernet-based credential encryption for SaaS deployments.

In self-hosted mode the master key is empty and credentials pass through
unencrypted (the user trusts their own infrastructure).

In SaaS mode the master key is set via the CREDENTIALS_MASTER_KEY env var
and all API keys/secrets stored in the database are encrypted at rest.
The worker decrypts them in memory before creating exchange instances.

Usage:
    # Generate a key (run once, store in env/secret manager):
    python -m opendrip.crypto.credentials generate

    # Encrypt a credential before storing in DB:
    encrypted = encrypt("my-api-key")

    # Decrypt in the worker before use:
    api_key = decrypt(encrypted)
"""

import os
import sys

from cryptography.fernet import Fernet, InvalidToken

_fernet: Fernet | None = None


def _get_fernet() -> Fernet | None:
    """Return a Fernet instance if CREDENTIALS_MASTER_KEY is set, else None."""
    global _fernet
    if _fernet is not None:
        return _fernet

    key = os.environ.get("CREDENTIALS_MASTER_KEY", "").strip()
    if not key:
        return None

    _fernet = Fernet(key.encode("utf-8") if isinstance(key, str) else key)
    return _fernet


def encrypt(plaintext: str) -> str:
    """Encrypt a string value. Returns the original value if no master key is configured."""
    f = _get_fernet()
    if f is None:
        return plaintext
    return f.encrypt(plaintext.encode("utf-8")).decode("utf-8")


def decrypt(ciphertext: str) -> str:
    """Decrypt a string value. Returns the original value if no master key is configured.

    Raises ValueError if decryption fails (wrong key or corrupted data).
    """
    f = _get_fernet()
    if f is None:
        return ciphertext
    try:
        return f.decrypt(ciphertext.encode("utf-8")).decode("utf-8")
    except InvalidToken as exc:
        raise ValueError("Failed to decrypt credential — check CREDENTIALS_MASTER_KEY") from exc


def generate_key() -> str:
    """Generate a new Fernet key. Print to stdout for use in env/secret manager."""
    return Fernet.generate_key().decode("utf-8")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "generate":
        print(generate_key())
    else:
        print("Usage: python -m opendrip.crypto.credentials generate")
        sys.exit(1)
