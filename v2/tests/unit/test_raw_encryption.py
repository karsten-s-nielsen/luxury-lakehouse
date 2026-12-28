"""S1 Task 6: raw deliveries are AES-256-GCM encrypted at rest on an encrypted-local lake (plan T6)."""

from __future__ import annotations

import base64
import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

import pytest
import zstandard
from cryptography.exceptions import InvalidTag

from lakehouse.raw.archive import Delivery, RawArchive, raw_key
from lakehouse.raw.encryption import decrypt_raw
from lakehouse.storage.keys import RootMap, StorageRootInfo
from lakehouse.storage.local import LocalStorage

_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
_WRONG = "fedcba9876543210"  # pragma: allowlist secret
_MARKER = b"markerzz-raw-secret"

# Two raw objects that `RawArchive.store` wrote with cryptography 50.0.2 and zstandard 0.25.0, the versions of the
# lock of `main` at 170d0e61. They prove that a later version of the two libraries still reads an object that is
# already in a lake. The text is base64, because `.gitattributes` normalises the line ends of a text file. Do not
# record them again with newer libraries: a new record proves nothing about the objects of an existing lake.
_GOLDEN_PAYLOAD: Final = "\n".join(
    f'{{"frame": {n}, "x": {n * 37 % 10007}, "y": {n * 91 % 6803}}}' for n in range(60)
).encode()
_GOLDEN_KEYED: Final = (
    "l7wXQpd/gRbqelOaeKpS5jJ/7wltB2MaSoTiPJ6IKCGW47MsZ7iajuPpEtkDCUb8OzsxjOZv"  # pragma: allowlist secret
    "3HRGMv8N5ETTUwTT6208UUBt/WO3SFryHc6YyRfXKL67qpRnhfvp6fPwGesVq/xELe5vsBtt"  # pragma: allowlist secret
    "tOOeGYMpydf0RDfZ/9WrnIgXTUDWmOb4WpTZEeIWcxopCeGTq35yunvP/POBigNgQMDE8mHW"  # pragma: allowlist secret
    "O7wkhcUeofwf+zLKl8vRE2eCf5JZw6x7Yq6i2+J3c0hGpcxQcGcT51FWWYQK7H7sDdrTb+Ln"  # pragma: allowlist secret
    "8eVZOrc5Jqryb5CGD+eaZfLct+uYoI3lNW2N1Twitno5CaWmugE6wsNdAPP3s6A++nWDtY17"  # pragma: allowlist secret
    "511q55K3B/2PssQb5T4f05psqk15Rs8BuEbXDBiCYKP9IyannjxzIdRhNLO9rzwzYn1MtYYX"  # pragma: allowlist secret
    "lpxvxSit129UZ+4Ff9cFGd35PEeUWkFrGLedHCcfDDxBN3f4rNe1tdoQQHClRSDN9ZYtlp0b"  # pragma: allowlist secret
    "VlLvDTPeJ2uK0/D9XhTo36bPadi+J6OgP6cL02RaMlsQcxbEtekn"  # pragma: allowlist secret
)
_GOLDEN_PLAIN: Final = (
    "KLUv/WA3B90LADYYMxSwaTk8AkAEDFmITFImmZIP7UvmYjMAKQAqAN63yypEFrGQFXW1t62T"  # pragma: allowlist secret
    "pk6dMo2Y5NjiW6YXKXFb+QlxRR3AQgLCwRAQBoEDgcHAQcFBIWuHFKOYjdHCKk45RSJZ/Piz"  # pragma: allowlist secret
    "gj4juHNFRH5CJC1onc1MPM4sK286e8Qtlgg5R7palbyYK9G8kImHlLhSt0zIaVpDQ2Q7/lyW"  # pragma: allowlist secret
    "urlGlFxX38pTtsYWCzXt68SR01cxmiKNI+wGLauXlN+UJWFxMvSFHQ6XpXt9OnQiVmk+Bo3L"  # pragma: allowlist secret
    "E4CzqCBWavsZkJOCkgcQECHSSsL48YH7GKv1vVw10zf0eX57xL6LVV1DX+doVN+mhCPqr3x7"  # pragma: allowlist secret
    "3kHNl9VXvv0IeGLAM1Nks0JcRq/IbASpGe8Y9CsGNFzvP3zYB3XsJZAw3jeYsa+2F/BdLZcw"  # pragma: allowlist secret
    "W42WsVltLGNXbSvgq1oqYaaaUvCoHUp8qjWBMu2xpCYVR7bxZ72z8lNbzohW3Zw12ZQbt8W3"  # pragma: allowlist secret
    "+EpYlBNkK4Q5lAI="  # pragma: allowlist secret
)


def _storage(base: Path) -> LocalStorage:
    roots = RootMap(
        lake=StorageRootInfo(local_path=base / "lake", hf_bucket=None, s3_bucket_path=None),
        restricted=StorageRootInfo(local_path=base / "lake-restricted", hf_bucket=None, s3_bucket_path=None),
    )
    (base / "lake").mkdir(parents=True, exist_ok=True)
    (base / "lake-restricted").mkdir(parents=True, exist_ok=True)
    return LocalStorage(roots)


def _delivery() -> Delivery:
    raw = b"<data>" + _MARKER * 100 + b"</data>"
    return Delivery.received(
        provider="skillcorner",
        channel="pining",
        native_match_id="m1",
        artifact="tracking",
        raw=raw,
        visibility="public",
        change_signal=None,
        fetched_at=datetime.now(UTC),
    )


def test_raw_encrypted_at_rest_and_reads_back(tmp_path: Path) -> None:
    storage = _storage(tmp_path)
    delivery = _delivery()
    arch = RawArchive(storage, enabled=True, key=_KEY)
    key = arch.store(delivery)
    assert key is not None
    stored = storage.get(key.root, key.path)
    assert _MARKER not in stored
    with pytest.raises(Exception):  # noqa: B017 - encrypted bytes are not a valid zstd frame
        zstandard.ZstdDecompressor().decompress(stored)
    assert arch.read(delivery.content_sha256) == delivery.decoded


def test_raw_unencrypted_is_plain_zstd(tmp_path: Path) -> None:
    storage = _storage(tmp_path)
    delivery = _delivery()
    arch = RawArchive(storage, enabled=True, key=None)
    key = arch.store(delivery)
    assert key is not None
    stored = storage.get(key.root, key.path)
    assert zstandard.ZstdDecompressor().decompress(stored) == delivery.decoded
    assert arch.read(delivery.content_sha256) == delivery.decoded


def test_encrypted_raw_uses_the_single_lake_root(tmp_path: Path) -> None:
    """Encrypted-local is a single root (spec S1 A-prime): a private raw delivery goes to the lake root, protected
    by the encryption, not to a restricted root. Unencrypted-local keeps the two-root split."""
    storage = _storage(tmp_path)
    private = Delivery.received(
        provider="skillcorner",
        channel="pining",
        native_match_id="m2",
        artifact="tracking",
        raw=b"<data>" + _MARKER * 50 + b"</data>",
        visibility="private",
        change_signal=None,
        fetched_at=datetime.now(UTC),
    )
    keyed = RawArchive(storage, enabled=True, key=_KEY).store(private)
    assert keyed is not None and keyed.root == "lake", "encrypted-local raw is single-root (lake)"
    plain = RawArchive(storage, enabled=True, key=None).store(private)
    assert plain is not None and plain.root == "restricted", "unencrypted-local keeps the two-root split"


def test_encrypted_raw_round_trip_preserves_both_classifications(tmp_path: Path) -> None:
    """S1-IMPL-05: a public and a private delivery both round-trip through the keyed single-root archive — each is
    stored (in the lake root), located and read back by its own content hash, so the public/private classification
    is not lost when the two-root split collapses to one encrypted root."""
    storage = _storage(tmp_path)
    archive = RawArchive(storage, enabled=True, key=_KEY)
    deliveries = {
        vis: Delivery.received(
            provider="skillcorner",
            channel="pining",
            native_match_id=f"m-{vis}",
            artifact="tracking",
            raw=f"<data>{vis}-{_MARKER.decode()}</data>".encode(),
            visibility=vis,
            change_signal=None,
            fetched_at=datetime.now(UTC),
        )
        for vis in ("public", "private")
    }
    for vis, delivery in deliveries.items():
        stored = archive.store(delivery)
        assert stored is not None and stored.root == "lake", f"{vis} raw is in the single lake root"
        assert archive.read(delivery.content_sha256) == delivery.decoded, f"{vis} raw reads back"


def test_wrong_key_cannot_read(tmp_path: Path) -> None:
    storage = _storage(tmp_path)
    delivery = _delivery()
    RawArchive(storage, enabled=True, key=_KEY).store(delivery)
    with pytest.raises(Exception):  # noqa: B017 - GCM auth failure on a wrong key
        RawArchive(storage, enabled=True, key=_WRONG).read(delivery.content_sha256)


def _golden_lake(tmp_path: Path, blob: str) -> tuple[LocalStorage, str]:
    """A lake that holds the stored object `blob` (base64) of the golden payload; returns the payload's sha256."""
    storage = _storage(tmp_path)
    sha256 = hashlib.sha256(_GOLDEN_PAYLOAD).hexdigest()
    storage.put_if_absent("lake", raw_key(sha256), base64.b64decode(blob))
    return storage, sha256


@pytest.mark.parametrize(
    ("blob", "key"),
    [pytest.param(_GOLDEN_KEYED, _KEY, id="keyed"), pytest.param(_GOLDEN_PLAIN, None, id="plain")],
)
def test_a_stored_object_of_the_old_libraries_reads(tmp_path: Path, blob: str, key: str | None) -> None:
    storage, sha256 = _golden_lake(tmp_path, blob)
    assert RawArchive(storage, enabled=True, key=key).read(sha256) == _GOLDEN_PAYLOAD


def test_a_changed_byte_of_a_keyed_object_is_refused(tmp_path: Path) -> None:
    stored = bytearray(base64.b64decode(_GOLDEN_KEYED))
    stored[12] ^= 1  # the first byte after the 12-byte nonce
    storage, sha256 = _golden_lake(tmp_path, base64.b64encode(bytes(stored)).decode())
    with pytest.raises(InvalidTag):
        RawArchive(storage, enabled=True, key=_KEY).read(sha256)


def test_decrypt_raw_gives_the_zstd_frame_of_the_old_libraries() -> None:
    frame = decrypt_raw(base64.b64decode(_GOLDEN_KEYED), _KEY)
    assert zstandard.ZstdDecompressor().decompress(frame) == _GOLDEN_PAYLOAD
