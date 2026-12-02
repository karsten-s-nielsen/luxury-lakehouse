"""The CLI test kit's `refused_commands` (review A12): the guard that a printed `lakehouse ...` command runs as written.

Its inputs are the defects that it exists for, so the guard is seen to fail on each: a `relocate` without `--to` and an
`account create` without the name (both printed by `lakehouse doctor`), and `config prune --lake ...` (printed by
`doctor --hf` in Task 21; the lake roots are options of the CLI itself). The break it catches in itself: a guard that
accepts every text, or one that refuses a command because prose follows it.
"""

from __future__ import annotations

from clikit import refused_commands


def test_a_command_that_the_cli_refuses_is_named() -> None:
    relocate = "lakehouse relocate --from <the old lake root> (deploy.md: moving a lake)"
    assert refused_commands(relocate) == ["lakehouse relocate --from <the old lake root>"]
    account = "lakehouse account create (the operator signs in with it)"
    assert refused_commands(account) == ["lakehouse account create"]
    prune = "lakehouse config prune --lake hf://buckets/<lake bucket> --restricted hf://buckets/<restricted bucket>"
    assert refused_commands(prune) == [prune]


def test_a_command_inside_prose_is_accepted() -> None:
    deploy = (
        "from a workstation: lakehouse deploy <host> --commit <commit>; a damaged release in use is switched away "
        "first (lakehouse deploy <host> --rollback, or a deploy of another commit) (deploy.md: deploying)"
    )
    assert refused_commands(deploy) == []
    assert refused_commands("see the log; lakehouse run --preflight names the step that fails") == []
    assert refused_commands("lakehouse verify, then lakehouse restore --to <a good version> (deploy.md)") == []
    assert refused_commands("change it with lakehouse init --mode <system|user> --run-as <user>") == []
    assert refused_commands("when no deploy or restart runs (lakehouse service status), remove the file") == []
    assert refused_commands("no command here") == []
