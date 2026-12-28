import pytest
from cryptography.fernet import Fernet

from opendrip.crypto import credentials
from opendrip.crypto.credentials import decrypt, encrypt

# Made with cryptography 45.0.7, only for this test. Credentials stored in a database
# must stay readable after an upgrade.
OLD_KEK = "PR9Ruheh_EjzVQbNOQH4TBkOhIQ-fMkm9siAskbiuN0="
OLD_CREDENTIAL = (
    "env:v1:gAAAAABrMrZky_r15aB3k2s2Q9-A3zWckmDPKOy3lGQg3X9EcHlKrMTPtxaTTDjVuyabp0U2gRC-P1bOvMU26Klp4arzz"
    "XtqnXfLEhpYU3m7j0CtAb6zaiRgZE7UMT1Yvc5oTZnFibEN:gAAAAABrMrZkGcid7A_RVjBhcpzfGJe9IUNYSJ6_gG7P517rIpS7"
    "sCtpRKesNq4VFZ8cAG2fy0HvUzYEjBDRC9gSCMl1Wm-zWw=="
)


@pytest.fixture
def set_env(monkeypatch):
    """Set the key variables and clear the per-process cache."""

    def _set(**variables):
        monkeypatch.setattr(credentials, "_kek_cache", None)
        monkeypatch.setattr(credentials, "_active_version_cache", credentials._ACTIVE_VERSION_UNSET)
        for name in ("CREDENTIALS_KEK_V1", "CREDENTIALS_KEK_V2", "CREDENTIALS_ACTIVE_KEK_VERSION"):
            monkeypatch.delenv(name, raising=False)
        for name, value in variables.items():
            monkeypatch.setenv(name, value)

    return _set


def test_reads_credentials_encrypted_by_an_older_version(set_env):
    set_env(CREDENTIALS_KEK_V1=OLD_KEK)
    assert decrypt(OLD_CREDENTIAL) == "sample-api-key"


def test_round_trip_never_exposes_the_plaintext(set_env):
    set_env(CREDENTIALS_KEK_V1=OLD_KEK, CREDENTIALS_ACTIVE_KEK_VERSION="v1")
    first, second = encrypt("my-secret"), encrypt("my-secret")

    assert first != second
    assert "my-secret" not in first
    assert decrypt(first) == decrypt(second) == "my-secret"


def test_old_credentials_stay_readable_while_rotating_keys(set_env):
    set_env(
        CREDENTIALS_KEK_V1=OLD_KEK,
        CREDENTIALS_KEK_V2=Fernet.generate_key().decode(),
        CREDENTIALS_ACTIVE_KEK_VERSION="v2",
    )
    assert encrypt("new").startswith("env:v2:")
    assert decrypt(OLD_CREDENTIAL) == "sample-api-key"


def test_wrong_key_is_an_error(set_env):
    set_env(CREDENTIALS_KEK_V1=Fernet.generate_key().decode())
    with pytest.raises(ValueError, match="Failed to decrypt"):
        decrypt(OLD_CREDENTIAL)


def test_plaintext_is_refused_when_encryption_is_configured(set_env):
    set_env(CREDENTIALS_KEK_V1=OLD_KEK)
    with pytest.raises(ValueError, match="not in envelope format"):
        decrypt("plain-key")


def test_without_keys_credentials_pass_through(set_env):
    set_env()
    assert encrypt("plain-key") == "plain-key"
    assert decrypt("plain-key") == "plain-key"
