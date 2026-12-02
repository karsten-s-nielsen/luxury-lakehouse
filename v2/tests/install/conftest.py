"""The install tier (local-install spec §16; plan Task 16): the install that the tier runs on (`installkit`)."""

from __future__ import annotations

import pytest
from installkit import Install, find_install


@pytest.fixture
def install() -> Install:
    return find_install()
