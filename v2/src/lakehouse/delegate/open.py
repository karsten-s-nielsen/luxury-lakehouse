"""The delegation object of a run, from its saved config (delegation spec D2, D18).

`lakehouse run` and `lakehouse reparse` call `open_delegation` and give the result to the run. The call makes no
port: the delegation object makes its two ports at its first opening. So a run with no token starts, and its first
fan-out records `delegate_unavailable`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from lakehouse.delegate.ports import Executor, StagingStore

if TYPE_CHECKING:
    from lakehouse.compute.base import Delegation
    from lakehouse.config.model import DelegateHfConfig, Settings
    from lakehouse.storage.base import Storage

__all__ = ["Ports", "hf_ports", "open_delegation"]

#: What makes the two ports of a delegation object. A call can raise `PortUnavailable`.
Ports = Callable[[], tuple[Executor, StagingStore]]


def hf_ports(config: DelegateHfConfig, env: Mapping[str, str]) -> Ports:
    """What makes the HF forms of the two ports (`delegate.hf.open_ports`), which read their two tokens from `env`.
    The Hub client loads at the call of the result, not before: a process that opens no port loads none."""

    def opened() -> tuple[Executor, StagingStore]:
        from lakehouse.delegate.hf import open_ports

        return open_ports(config, env)

    return opened


def open_delegation(
    settings: Settings, storage: Storage, env: Mapping[str, str], *, ports: Ports | None = None
) -> Delegation | None:
    """The delegation object of a run with these settings, or None with `delegate.mode: off`.

    `ports` makes the executor and the staging store; with None they are the HF forms (`delegate.hf.open_ports`),
    which read their two tokens from `env`."""
    config = settings.delegate
    if config.mode == "off":
        return None
    # At call time: a run that does not delegate loads no code of the fan-out, and no Hub client.
    from lakehouse.delegate.fanout import JobDelegation

    return JobDelegation(config, storage, ports if ports is not None else hf_ports(config.hf, env))
