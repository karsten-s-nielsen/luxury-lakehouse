"""The web entrypoint (plan Task 29): `lakehouse.wiring.build_services` composes one of each Ops service over a real
lake with no network, and `lakehouse.web.main.serve` builds the Flask app and the Gui and serves them through an
injected runner (so no server starts in the test). The entry point builds the one catalog reader of the page services
and closes it (telemetry spec O15 rule 6)."""

from __future__ import annotations

import signal
from collections.abc import Mapping
from importlib import import_module
from typing import Any, Final, cast

import pytest
from lakekit import LakeKit
from pagekit import built_app
from runkit import active, save_settings

from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.roots import ResolvedRoots
from lakehouse.ui import shell
from lakehouse.wiring import build_services

#: gevent, the serving mode of the web process (`test_the_server_runs_in_gevent_mode`). It has no type stubs.
_GEVENT: Final[Any] = import_module("gevent")


def test_build_services_composes_every_service_offline(kit: LakeKit) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    resolved = ResolvedRoots(roots=kit.roots, source="bootstrap")
    services = build_services(kit.storage, resolved, env={}, catalog=kit.reads)
    assert isinstance(services, shell.Services)
    # every page renders from the composed services (a real catalog read, no network) through the one render path
    for route in shell.page_routes():
        assert shell.render_for(route, services, "operator")


def test_serve_builds_app_and_gui_without_starting(kit: LakeKit, monkeypatch: Any) -> None:
    from lakehouse.web import main

    save_settings(kit.storage, [active("idsse_public")])
    env = {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
    }
    app, gui = built_app(kit, env)
    assert app.config["LAKEHOUSE_MODE"] == "local"
    app.testing = True
    client = app.test_client()
    base = "https://localhost"
    assert client.get("/ops/ping", base_url=base).status_code == 302  # the sign-in guard is wired
    assert gui is not None

    # B04 / spec S04: the sign-in guard is the primary source protection — an anonymous GET of the stylesheet or any
    # .py source is redirected (the Taipy catch-all is not an open endpoint), so no anonymous leak is possible.
    assert client.get("/styles.css", base_url=base).status_code == 302
    assert client.get("/shell.py", base_url=base).status_code == 302
    # signed in: the stylesheet is served (ui/.taipyignore anchors the matcher at ui/, so styles.css resolves), and the
    # ui source is excluded (404). A web/ source request is never served as source (it raises in the matcher → 500).
    from lakehouse.web.auth_local import SESSION_USER
    from lakehouse.web.sessions import ValidLogins

    valid = cast("ValidLogins", app.config["LAKEHOUSE_VALID_LOGINS"])
    with client.session_transaction() as sess:
        sess[SESSION_USER] = "ops"
        valid.mint(sess)
    assert client.get("/styles.css", base_url=base).status_code == 200
    assert client.get("/shell.py", base_url=base).status_code == 404
    assert client.get("/main.py", base_url=base).status_code != 200  # web/ source never served (C08)

    calls: list[int] = []
    main.serve(env, run=True, runner=lambda a, g, port: calls.append(port))
    assert calls == [main.DEFAULT_PORT]  # the runner is called instead of starting a server


def test_security_headers_on_every_response(kit: LakeKit) -> None:
    """Audit S2: every response carries the defence-in-depth headers (CSP, HSTS, nosniff, X-Frame-Options), set by
    the `after_request` so even a sign-in redirect (302) gets them."""

    save_settings(kit.storage, [active("idsse_public")])
    env = {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
    }
    app, _ = built_app(kit, env)
    app.testing = True
    response = app.test_client().get("/ops/ping", base_url="https://localhost")
    assert response.status_code == 302  # the after_request runs on the sign-in redirect too

    csp = response.headers.get("Content-Security-Policy", "")
    assert "default-src 'self'" in csp
    assert "frame-ancestors 'none'" in csp
    assert "object-src 'none'" in csp
    assert "https://fonts.gstatic.com" in csp  # font-src allows the Material Symbols @font-face in ui/styles.css
    assert response.headers.get("Strict-Transport-Security", "").startswith("max-age=")
    assert response.headers.get("X-Content-Type-Options") == "nosniff"
    assert response.headers.get("X-Frame-Options") == "DENY"


def test_content_provider_endpoint_allows_same_origin_framing(kit: LakeKit) -> None:
    """Taipy content providers (`<|part|content=…|>`, e.g. the Workflows DAG SVG) render in a SAME-ORIGIN iframe served
    from `/taipy-user-content/`. The default `X-Frame-Options: DENY` / `frame-ancestors 'none'` blocked the page from
    framing its own content — the iframe showed a broken-content icon (seen live on the Mac 2026-11-05, the content
    endpoint returned 200 with the real `<svg>` but DENY). That ONE endpoint family is relaxed to same-origin framing;
    cross-origin clickjacking stays blocked and every real page keeps `DENY` / `'none'` (asserted above)."""

    save_settings(kit.storage, [active("idsse_public")])
    env = {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
    }
    app, _ = built_app(kit, env)
    app.testing = True
    response = app.test_client().get("/taipy-user-content/TaIpY?variable_name=x", base_url="https://localhost")

    assert response.headers.get("X-Frame-Options") == "SAMEORIGIN"  # the page may frame its own content endpoint
    csp = response.headers.get("Content-Security-Policy", "")
    assert "frame-ancestors 'self'" in csp and "frame-ancestors 'none'" not in csp  # same-origin, not nobody
    assert "default-src 'self'" in csp and "object-src 'none'" in csp  # the rest of the strong policy is unchanged


def test_taipyignore_excludes_python_source_from_static_serving() -> None:
    """Taipy serves the Gui's _root_dir (the ui/ package) as static; .taipyignore must exclude the .py source from
    signed-in callers while keeping styles.css served (review V2UI-14)."""
    from collections.abc import Callable
    from pathlib import Path

    from gitignore_parser import parse_gitignore  # pyright: ignore[reportMissingTypeStubs, reportUnknownVariableType]

    ui_dir = Path(shell.__file__).resolve().parent
    ignore = ui_dir / ".taipyignore"
    assert ignore.is_file(), ".taipyignore must exist at the Gui _root_dir (the ui/ package)"
    # B04 / spec S04: it must live in ui/ ONLY. A web/.taipyignore would anchor the one matcher at web/, so serving
    # ui/styles.css would raise ValueError (a 500 → unstyled Space). Under `python -m lakehouse.web` Taipy reads the
    # web/ ignore first, else falls back to this ui/ one, so the matcher anchors at ui/.
    web_dir = ui_dir.parent / "web"
    assert not (web_dir / ".taipyignore").exists(), "no web/.taipyignore: it would 500 the stylesheet (B04)"
    matches = cast("Callable[[str], bool]", parse_gitignore(ignore))
    assert matches(str(ui_dir / "shell.py"))  # the shell source is NOT served
    assert matches(str(ui_dir / "pages" / "monitoring.py"))  # a page source is NOT served
    assert not matches(str(ui_dir / "styles.css"))  # the stylesheet IS served


def test_the_served_page_has_each_state_colour_as_a_variable(kit: LakeKit) -> None:
    """The colour of a state is a key of the stylekit (telemetry spec O10). Taipy writes each key of the stylekit into
    the page as a CSS variable, so a rule of `ui/styles.css` names the variable and holds no colour of its own. If
    Taipy stops doing that, the cell marks lose their colours, and this test says so."""
    from lakehouse.ui.palette import BAD_ON_PAPER, GOOD_ON_PAPER, MUTED_ON_PAPER, WATCH_ON_PAPER
    from lakehouse.web.auth_local import SESSION_USER
    from lakehouse.web.sessions import ValidLogins

    save_settings(kit.storage, [active("idsse_public")])
    env = {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
    }
    app, _ = built_app(kit, env)
    app.testing = True
    client = app.test_client()
    valid = cast("ValidLogins", app.config["LAKEHOUSE_VALID_LOGINS"])
    with client.session_transaction() as sess:
        sess[SESSION_USER] = "ops"
        valid.mint(sess)  # a valid login: `/` is then the Taipy shell, not the public page
    page = client.get("/", base_url="https://localhost")
    assert page.status_code == 200
    body = page.get_data(as_text=True)
    # the public page inlines the same variables from `css_root_block`; this must be the page that Taipy serves
    assert "ll-public" not in body and "taipy" in body.lower()
    for name, colour in (
        ("good", GOOD_ON_PAPER),
        ("watch", WATCH_ON_PAPER),
        ("bad", BAD_ON_PAPER),
        ("muted", MUTED_ON_PAPER),
    ):
        assert f"--color-state-{name}:{colour};" in body, name


# --- the lifetime of the one catalog reader (telemetry spec O15 rule 6) -----------------------------------------------


def _env(kit: LakeKit) -> dict[str, str]:
    save_settings(kit.storage, [active("idsse_public")])
    return {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
    }


@pytest.fixture
def closes(monkeypatch: pytest.MonkeyPatch) -> list[CatalogReads]:
    """Each reader that is closed during the test, in the order of the calls."""
    closed: list[CatalogReads] = []
    close = CatalogReads.close

    def recorded(self: CatalogReads) -> None:
        closed.append(self)
        close(self)

    monkeypatch.setattr(CatalogReads, "close", recorded)
    return closed


def test_the_entry_point_closes_the_reader_when_the_server_stops(kit: LakeKit, closes: list[CatalogReads]) -> None:
    """Each builder of a reader closes it. The entry point builds the reader of the page services, so it closes
    that reader when the server call ends: with a normal end, and with an error."""
    from lakehouse.web import main

    open_readers: list[object] = []

    def returns(app: Any, gui: Any, port: int) -> None:
        assert closes == []  # the reader is open while the server runs
        open_readers.append(app.config["LAKEHOUSE_CATALOG_READS"])

    app, _ = main.serve(_env(kit), run=True, runner=returns)
    assert isinstance(app.config["LAKEHOUSE_CATALOG_READS"], CatalogReads)
    assert closes == open_readers == [app.config["LAKEHOUSE_CATALOG_READS"]]

    def raises(app: Any, gui: Any, port: int) -> None:
        open_readers.append(app.config["LAKEHOUSE_CATALOG_READS"])
        raise RuntimeError("the server failed")

    with pytest.raises(RuntimeError, match="the server failed"):
        main.serve(_env(kit), run=True, runner=raises)
    assert closes == open_readers and len(closes) == 2


def test_the_reader_of_the_pages_reads_the_environment_that_serve_was_given(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One composition has one source of the environment (reviewers A and B, CALT-AM1-IMPL-A-C4, SKTI-AM1I-C02): the
    page services get the `env` of `serve`, so the kept reader gets it too, with the encryption key that it holds."""
    from lakehouse.web import main

    given: list[Mapping[str, str] | None] = []
    build = CatalogReads.__init__

    def recorded(self: CatalogReads, storage: Any, *, env: Mapping[str, str] | None = None) -> None:
        given.append(env)
        build(self, storage, env=env)

    monkeypatch.setattr(CatalogReads, "__init__", recorded)
    env = _env(kit)
    app, _ = main.serve(env, run=False)
    try:
        assert given == [env]
    finally:
        cast("CatalogReads", app.config["LAKEHOUSE_CATALOG_READS"]).close()


def test_a_failure_of_the_build_closes_the_reader(
    kit: LakeKit, closes: list[CatalogReads], monkeypatch: pytest.MonkeyPatch
) -> None:
    from lakehouse.web import main

    def broken(services: object) -> Any:
        raise RuntimeError("the Gui did not build")

    monkeypatch.setattr(shell, "build_gui", broken)
    with pytest.raises(RuntimeError, match="the Gui did not build"):
        main.serve(_env(kit), run=False)
    assert len(closes) == 1


def test_a_caller_that_does_not_run_the_server_can_close_the_reader(kit: LakeKit, closes: list[CatalogReads]) -> None:
    from lakehouse.web import main

    app, _ = main.serve(_env(kit), run=False)
    reader = cast("object", app.config["LAKEHOUSE_CATALOG_READS"])
    assert isinstance(reader, CatalogReads)
    assert closes == []  # with no server call, the caller has the reader
    reader.close()
    assert closes == [reader]


def test_a_sigterm_is_a_normal_stop_while_the_server_call_runs(kit: LakeKit) -> None:
    """The Space runs the server as process 1, which ignores a SIGTERM that has no handler, and launchd stops a
    service with SIGTERM. So the entry point sets a handler for the length of the server call. The handler raises
    nothing where it runs: it hands `KeyboardInterrupt` to the main greenlet, which gets it at its next wait. That is
    the stop of Ctrl-C, which the Taipy server ends on in the normal way, and the call returns. A second SIGTERM
    while the stop runs does nothing more. The real signal is sent in `tests/e2e/test_web_stop.py`, on macOS and
    Linux."""
    from lakehouse.web import main

    before = signal.getsignal(signal.SIGTERM)
    steps: list[str] = []

    def runner(app: Any, gui: Any, port: int) -> None:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler) and handler is not before
        handler(signal.SIGTERM, None)  # it raises nothing in the greenlet that runs it
        handler(signal.SIGTERM, None)  # a second SIGTERM while the stop runs
        steps.append("asked")
        try:
            _GEVENT.sleep(3)  # the server call: the main greenlet waits in the loop
        except KeyboardInterrupt:
            steps.append("stopped")
            try:
                _GEVENT.sleep(0.2)
            except KeyboardInterrupt:
                steps.append("stopped a second time")
            raise

    main.serve(_env(kit), run=True, runner=runner)  # a SIGTERM is a normal stop: the call returns
    assert steps == ["asked", "stopped"]
    assert signal.getsignal(signal.SIGTERM) is before  # the handler of before is back
    built_app(kit, _env(kit))
    assert signal.getsignal(signal.SIGTERM) is before  # a build with no server call sets no handler


def test_a_sigterm_that_a_socket_handler_takes_still_stops_the_server_call(kit: LakeKit) -> None:
    """CPython runs a signal handler in the greenlet that runs at that moment. engineio runs each event handler of a
    socket inside a bare `except:` (`engineio/server.py`, `_trigger_event`), and its service task ends on
    `KeyboardInterrupt`. So a stop that the handler raised in such a greenlet was logged there, and the server went
    on (the stop test on the Mac, 2026-11-28: one stop in six did not end in 30 s). The stop must reach the main
    greenlet wherever the handler runs."""
    from lakehouse.web import main

    stopped: list[bool] = []

    def runner(app: Any, gui: Any, port: int) -> None:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)

        def socket_event() -> None:  # the form of `engineio.Server._trigger_event`
            try:
                handler(signal.SIGTERM, None)
            except:  # noqa: E722, S110 - the bare `except` of engineio is what this test is about
                pass

        try:
            # the server call: a socket client whose event handler takes the SIGTERM, then the main greenlet waits in
            # the loop. The stop reaches the main greenlet at its first wait.
            _GEVENT.spawn(socket_event).join()
            _GEVENT.sleep(3)
        except KeyboardInterrupt:
            stopped.append(True)
            raise

    main.serve(_env(kit), run=True, runner=runner)
    assert stopped == [True]


def test_a_stop_that_the_server_call_did_not_take_is_withdrawn(kit: LakeKit) -> None:
    """A SIGTERM at the very end of the server call puts a stop on the loop that the main greenlet has not taken yet.
    It must not reach the main greenlet after the call: it would stop what runs next (the close of the reader, or
    the code after `serve`)."""
    from lakehouse.web import main

    def runner(app: Any, gui: Any, port: int) -> None:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)  # the call ends before the main greenlet waits again

    main.serve(_env(kit), run=True, runner=runner)
    late: list[bool] = []
    try:
        _GEVENT.sleep(0.2)  # the next wait of the main greenlet
    except KeyboardInterrupt:
        late.append(True)
    assert late == []


def test_the_web_process_opens_no_browser(kit: LakeKit) -> None:
    """Taipy opens a browser when its server starts, by default (`run_browser`, `taipy/gui/_default_config.py`). A
    web process must not: the service on the Mac would open a tab at each start, the container of the Space has no
    browser, and the stop test on the Mac opened a tab at each run, whose requests then reached the server under
    test. The server reads the setting with this call (`taipy/gui/server.py`, `_Server.run`)."""
    _app, gui = built_app(kit, _env(kit))
    assert gui._get_config("run_browser", True) is False
