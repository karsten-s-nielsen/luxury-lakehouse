"""The id of a lake and the owner mark of its staging bucket (delegation spec D13, R37).

A lake has no id of its own in the catalog: its config names it by its path or its bucket. The staging bucket holds
stored parts and results of one lake, so the bucket must know which lake it serves. The lake gets a random id in the
object `delegate/identity.json` of the lake root, beside `config/settings.json`. The id moves with the lake, and two
lakes that are made at one path differ. The root of the bucket holds an owner mark with that id. A bucket whose mark
names another lake is never used.

A document that cannot be read is an error and is never replaced: a new id would make the lake a stranger to its
own bucket, and a replaced mark would give the bucket of one lake to another.
"""

from __future__ import annotations

import re
import uuid
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from lakehouse.delegate.layout import OWNER_MARK
from lakehouse.delegate.ports import StagingStore, require_private
from lakehouse.formats import refused_fields
from lakehouse.storage.base import Storage

__all__ = ["IDENTITY_KEY", "WrongLake", "check_owner", "claim", "lake_id", "read_lake_id", "read_owner", "wrong_owner"]

#: The key of the identity object in the lake root.
IDENTITY_KEY: Final = "delegate/identity.json"

_ID: Final = re.compile(r"[0-9a-f]{32}")


class WrongLake(Exception):  # noqa: N818 - a state of the bucket that ends a fan-out (`delegate_wrong_lake`)
    """The mark of the bucket names another lake id (spec D13)."""


class _Identity(BaseModel):
    """The document of the identity object and of the owner mark."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1]
    lake_id: str

    @field_validator("lake_id")
    @classmethod
    def _hex(cls, value: str) -> str:
        if not _ID.fullmatch(value):
            raise ValueError("a lake id is 32 hexadecimal characters")
        return value


def _dump(lake: str) -> bytes:
    return _Identity(schema_version=1, lake_id=lake).model_dump_json().encode("utf-8")


def _parse(raw: bytes, name: str) -> str:
    try:
        return _Identity.model_validate_json(raw).lake_id
    except ValidationError as exc:
        raise ValueError(
            f"{name} is not a valid identity document ({refused_fields(exc)}): it is not replaced"
        ) from exc


def read_lake_id(storage: Storage) -> str | None:
    """The id of the lake, or None when the lake has none yet. A document that cannot be read is a `ValueError`."""
    try:
        raw = storage.get("lake", IDENTITY_KEY)
    except FileNotFoundError:
        return None
    return _parse(raw, IDENTITY_KEY)


def lake_id(storage: Storage) -> str:
    """The id of the lake. A lake without an id gets one: a first fan-out and a first `lakehouse delegate prove` make
    it. The id that the lake holds after the write is the id that is given, so two callers get one id.

    A local lake has a create-if-absent for every key. An HF lake has one only for the keys of the S3 gateway
    (`storage.hf.HfStorage.put_if_absent`), and this object is a config-side object like `config/settings.json`,
    which the other channel writes. There the write is a plain write. Each caller holds the run lease (spec R8 and
    test T34), so one coordinator writes at a time.
    """
    found = read_lake_id(storage)
    if found is not None:
        return found
    data = _dump(uuid.uuid4().hex)
    if storage.roots.lake.local_path is not None:
        storage.put_if_absent("lake", IDENTITY_KEY, data)
    else:
        storage.put("lake", IDENTITY_KEY, data)
    made = read_lake_id(storage)
    if made is None:
        raise ValueError(f"{IDENTITY_KEY} is not in the lake root after its write")
    return made


def read_owner(store: StagingStore) -> str | None:
    """The lake id of the owner mark of the staging store, or None for a store with no mark. A mark that cannot
    be read is a `ValueError`."""
    try:
        raw = store.read(OWNER_MARK)
    except FileNotFoundError:
        return None
    return _parse(raw, OWNER_MARK)


def wrong_owner(owner: str | None, lake: str | None, bucket: str | None = None) -> str | None:
    """Why the staging bucket is not that of this lake, for a text, or None: its owner mark names the lake, or it has
    no mark. `lake` is None for a lake with no id yet, and `bucket` is the id of the bucket on the Hub."""
    if owner is None or owner == lake:
        return None
    mine = "this lake has no lake id yet" if lake is None else f"this lake is {lake}"
    return f"the staging bucket{f' {bucket}' if bucket else ''} has the owner mark of lake {owner}, and {mine}"


def check_owner(store: StagingStore, lake: str) -> None:
    """Check that the staging store serves the lake with the id `lake`: raise `WrongLake` when its owner mark names
    another id. A store with no mark is free: the first use writes the mark. The store has no conditional write, so
    the mark is read again after the write: a lake whose mark did not stay stops."""
    owner = read_owner(store)
    if owner is None:
        store.put(OWNER_MARK, _dump(lake))
        owner = read_owner(store)
        if owner is None:
            raise ValueError(f"{OWNER_MARK} is not in the staging bucket after its write")
    wrong = wrong_owner(owner, lake)
    if wrong is not None:
        raise WrongLake(f"{wrong}: a copy of a lake needs its own bucket (delegate.hf.bucket)")


def claim(store: StagingStore, storage: Storage) -> str:
    """The checks before the first upload to a staging store (spec D13): it is private (else `NotPrivate`), and its
    owner mark names this lake (else `WrongLake`). A first use writes the mark. It gives the id of the lake."""
    require_private(store)
    lake = lake_id(storage)
    check_owner(store, lake)
    return lake
