"""The deploy's hosts file (local-install spec §12.1; plan Task 12).

The breaks these catch: a deploy that guesses a host's SSH target, install root or config folder instead of reading
them; an error that leaves the operator to find the form of the file; and an SSH target that `ssh` would read as an
option.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lakehouse.deploy.hosts import HOSTS_EXAMPLE, HfTarget, LocalHost, load_hosts
from lakehouse.errors import ConfigError

_MAC = """
[local.mac-mini]
ssh = "operator@192.0.2.10"
install_root = "/Volumes/Development/lakehouse"
config_dir = "/Volumes/Development/lakehouse/config-home"
app_origin = "http://mac-mini.local:7860"

[hf]
ops_space = "owner/lakehouse-ops"
job_space = "owner/lakehouse-job"
lake_bucket = "owner/lakehouse-lake"
restricted_bucket = "owner/lakehouse-restricted"
scheduled_job_id = "0123456789abcdef01234567"
"""


def _hosts(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "hosts.toml"
    path.write_text(text, encoding="utf-8")
    return path


def test_a_hosts_file_gives_its_local_hosts_and_the_hf_target(tmp_path: Path) -> None:
    hosts = load_hosts(_hosts(tmp_path, _MAC))
    assert hosts.host("mac-mini") == LocalHost(
        name="mac-mini",
        ssh="operator@192.0.2.10",
        install_root="/Volumes/Development/lakehouse",
        config_dir="/Volumes/Development/lakehouse/config-home",
        app_origin="http://mac-mini.local:7860",
    )
    assert hosts.hf_target() == HfTarget(
        ops_space="owner/lakehouse-ops",
        job_space="owner/lakehouse-job",
        lake_bucket="owner/lakehouse-lake",
        restricted_bucket="owner/lakehouse-restricted",
        scheduled_job_id="0123456789abcdef01234567",
    )


def test_missing_hosts_file_or_entry_names_the_example_and_the_key(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match=r"hosts\.example\.toml") as missing_file:
        load_hosts(tmp_path / "absent.toml")
    assert str(tmp_path / "absent.toml") in str(missing_file.value)
    hosts = load_hosts(_hosts(tmp_path, _MAC))
    with pytest.raises(ConfigError, match=r"\[local\.laptop\]") as missing_host:
        hosts.host("laptop")
    assert HOSTS_EXAMPLE in str(missing_host.value)
    without_root = _MAC.replace('install_root = "/Volumes/Development/lakehouse"\n', "")
    with pytest.raises(ConfigError, match=r"\[local\.mac-mini\].*install_root") as missing_key:
        load_hosts(_hosts(tmp_path, without_root))
    assert HOSTS_EXAMPLE in str(missing_key.value)
    with pytest.raises(ConfigError, match=r"\[hf\]"):
        load_hosts(_hosts(tmp_path, _MAC.split("[hf]")[0])).hf_target()


def test_an_ssh_target_that_ssh_reads_as_an_option_is_refused(tmp_path: Path) -> None:
    bad = _MAC.replace('ssh = "operator@192.0.2.10"', 'ssh = "-oProxyCommand=touch /tmp/x"')
    with pytest.raises(ConfigError, match="ssh"):
        load_hosts(_hosts(tmp_path, bad))


def test_the_example_file_in_the_repo_loads(tmp_path: Path) -> None:
    example = Path(__file__).resolve().parents[2] / HOSTS_EXAMPLE
    hosts = load_hosts(example)
    assert hosts.local and hosts.hf_target().ops_space
