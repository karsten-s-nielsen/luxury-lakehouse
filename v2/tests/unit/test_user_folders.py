"""The user config folder follows the environment that a caller gives it (local-install spec §4.1).

The break this catches: a caller that hands a test's or a task's environment and still gets the folder of the process's
own home, so a test on the Mac sees the operator's real credentials file (Task 17, the Mac's full tier).
"""

from __future__ import annotations

from pathlib import Path

from lakehouse.user_folders import user_config_folder


def test_the_folder_follows_the_given_home_on_macos_and_linux(tmp_path: Path) -> None:
    home = tmp_path / "home"
    assert user_config_folder({"HOME": str(home)}, platform="darwin") == home / "Library" / "Application Support"
    assert user_config_folder({"HOME": str(home)}, platform="linux") == home / ".config"
    assert user_config_folder({"HOME": str(home), "XDG_CONFIG_HOME": str(tmp_path / "x")}, platform="linux") == (
        tmp_path / "x"
    )


def test_the_folder_follows_the_given_appdata_on_windows(tmp_path: Path) -> None:
    assert user_config_folder({"APPDATA": str(tmp_path / "roaming")}, platform="win32") == tmp_path / "roaming"


def test_without_a_home_the_folder_is_the_process_home() -> None:
    assert user_config_folder({}, platform="darwin") == Path.home() / "Library" / "Application Support"
