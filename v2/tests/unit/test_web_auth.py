"""The web server and sign-in (spec §19, §20; plan Task 27): every Ops route needs a signed-in user; HF mode runs an
OAuth code flow with an allow-list; local mode checks one Argon2id operator; sessions are HttpOnly and SameSite=Lax
(Secure in HF mode, dropped for the local LAN install); every state-changing request needs a CSRF token; no secret
reaches a rendered page.

The allow-list tests inject `hf_login`, so they check the allow-list and the session with no token exchange. The
token exchange itself runs with the real authlib client against the synthetic provider of `oidckit`, and no test
sends a request to a real identity provider. The local path uses the real `AccountService` on a lake that the kit
made."""

from __future__ import annotations

import re
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from authlib.integrations.base_client.errors import MismatchingStateError
from joserfc.errors import InvalidClaimError, MissingClaimError
from lakekit import LakeKit
from oidckit import AUTHORIZE, DISCOVERY, ISSUER, JWKS, TOKEN, FakeProvider
from requests.adapters import HTTPAdapter
from sourcekit import V2_ROOT

from lakehouse.config.model import load_defaults
from lakehouse.services.account import AccountService
from lakehouse.web.app import create_app

PASSWORD = "correct horse battery staple"  # noqa: S105 - a test value  # pragma: allowlist secret
CLIENT_SECRET = "oauth-client-secret-value-123"  # noqa: S105 - a test value  # pragma: allowlist secret
HF_ENV = {
    "OAUTH_CLIENT_ID": "client-id",
    "OAUTH_CLIENT_SECRET": CLIENT_SECRET,
    "OPENID_PROVIDER_URL": "https://huggingface.co",
    "OAUTH_SCOPES": "openid profile",
    "OPS_ALLOWED_USERS": "alice, karsten",
    "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",  # pragma: allowlist secret
}


def _settings() -> Any:
    return load_defaults("laptop")


def _local_app(kit: LakeKit, *, env: Mapping[str, str] | None = None) -> Any:
    # pragma: allowlist nextline secret
    merged = {"LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value", **(env or {})}
    app = create_app(_settings(), mode="local", accounts=AccountService(kit.storage), env=merged)
    app.testing = True
    return app


def _hf_app(*, hf_login: Any = None, env: Mapping[str, str] | None = None) -> Any:
    app = create_app(_settings(), mode="hf", env={**HF_ENV, **(env or {})}, hf_login=hf_login)
    app.testing = True
    return app


def _client(app: Any) -> Any:
    return app.test_client()


def _csrf(client: Any, path: str = "/signin") -> str:
    page = client.get(path, base_url="https://localhost")
    token = page.headers.get("X-CSRF-Token")
    assert token
    return token


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> FakeProvider:
    """The synthetic identity provider, in place of the transport of `requests`: no request leaves the test."""
    fake = FakeProvider(client_id=HF_ENV["OAUTH_CLIENT_ID"])
    monkeypatch.setattr(HTTPAdapter, "send", fake.send)
    return fake


def _start_sign_in(client: Any) -> dict[str, list[str]]:
    """The query of the redirect to the provider's authorisation endpoint."""
    reply = client.get("/auth/login", base_url="https://localhost")
    assert reply.status_code == 302
    target = urlsplit(str(reply.headers["Location"]))
    assert f"{target.scheme}://{target.netloc}{target.path}" == ISSUER + AUTHORIZE
    return parse_qs(target.query)


def _callback(client: Any, state: str) -> Any:
    query = {"code": "fake-code", "state": state}
    return client.get("/auth/callback", query_string=query, base_url="https://localhost")


def _assert_signed_out(client: Any) -> None:
    with client.session_transaction() as current:
        assert "user" not in current
    assert client.get("/ops/ping", base_url="https://localhost").status_code == 302


def test_anonymous_redirected_to_signin(kit: LakeKit) -> None:
    client = _client(_local_app(kit))
    reply = client.get("/ops/ping", base_url="https://localhost")
    assert reply.status_code == 302 and "/signin" in reply.headers["Location"]
    signin = client.get("/signin", base_url="https://localhost")
    assert signin.status_code == 200  # the sign-in page itself is open


def test_local_password_argon2(kit: LakeKit) -> None:
    AccountService(kit.storage).create("ops", PASSWORD)
    stored = kit.storage.get("lake", "config/account.json").decode()
    assert "$argon2id$" in stored and PASSWORD not in stored
    client = _client(_local_app(kit))
    token = _csrf(client)
    wrong = client.post(
        "/signin",
        data={"username": "ops", "password": "wrong", "csrf_token": token},  # pragma: allowlist secret
        base_url="https://localhost",
    )
    assert wrong.status_code == 200 and b"did not match" in wrong.data  # stays on the page, no session
    assert client.get("/ops/ping", base_url="https://localhost").status_code == 302
    ok = client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    assert ok.status_code == 302 and urlsplit(str(ok.headers["Location"])).path == "/"  # Taipy at / (Option 3)
    assert client.get("/ops/ping", base_url="https://localhost").data == b"pong"


def test_global_guard_protects_undecorated_routes(kit: LakeKit) -> None:
    """A route added without `@login_required` (as a Taipy page is in Task 28) is still behind the global guard."""
    app = _local_app(kit)
    app.add_url_rule("/ops/plain", "plain", lambda: "plain")  # no @login_required: only the global guard covers it
    client = _client(app)
    assert client.get("/ops/plain", base_url="https://localhost").status_code == 302
    AccountService(kit.storage).create("ops", PASSWORD)
    token = _csrf(client)
    client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    assert client.get("/ops/plain", base_url="https://localhost").data == b"plain"


def test_user_not_on_allow_list_refused(kit: LakeKit) -> None:
    refused = _client(_hf_app(hf_login=lambda: "mallory"))
    with refused.session_transaction() as prior:
        prior["user"] = "a-stale-session"  # a prior session must be dropped when the re-auth is refused
    reply = refused.get("/auth/callback", base_url="https://localhost")
    assert reply.status_code == 403 and b"not allowed" in reply.data
    with refused.session_transaction() as after:
        assert "user" not in after  # the refusal cleared the stale session
    assert refused.get("/ops/ping", base_url="https://localhost").status_code == 302
    allowed = _client(_hf_app(hf_login=lambda: "karsten"))
    ok = allowed.get("/auth/callback", base_url="https://localhost")
    assert ok.status_code == 302 and urlsplit(str(ok.headers["Location"])).path == "/"  # Taipy at / (Option 3)
    assert allowed.get("/ops/ping", base_url="https://localhost").data == b"pong"


def test_csrf_required_on_post(kit: LakeKit) -> None:
    client = _client(_local_app(kit))
    AccountService(kit.storage).create("ops", PASSWORD)
    no_token = client.post("/signin", data={"username": "ops", "password": PASSWORD}, base_url="https://localhost")
    assert no_token.status_code == 400 and b"CSRF" in no_token.data
    token = _csrf(client)
    bad = client.post(
        "/signin",
        data={"username": "ops", "password": PASSWORD, "csrf_token": token + "x"},
        base_url="https://localhost",
    )
    assert bad.status_code == 400


def test_session_cookie_flags(kit: LakeKit) -> None:
    AccountService(kit.storage).create("ops", PASSWORD)
    client = _client(_local_app(kit))
    token = _csrf(client)
    reply = client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    cookies = reply.headers.get_all("Set-Cookie")
    session = next(c for c in cookies if c.startswith("session="))
    lowered = session.lower()
    # Local mode is a LAN install reached over plain http, so the session cookie is NOT Secure (a Secure cookie is
    # dropped on http except on localhost, which would block sign-in from another LAN host); it stays HttpOnly +
    # SameSite=Lax. HF mode keeps Secure — asserted in test_session_cookie_secure_per_mode.
    assert "httponly" in lowered and "samesite=lax" in lowered
    assert "secure" not in lowered


def test_session_cookie_secure_per_mode(kit: LakeKit) -> None:
    """HF mode is served over HTTPS, so its session cookie keeps the Secure flag; the local LAN install drops it so
    sign-in works over plain http from another host (Option B)."""
    assert _hf_app().config["SESSION_COOKIE_SECURE"] is True
    assert _local_app(kit).config["SESSION_COOKIE_SECURE"] is False


def test_signin_page_is_styled(kit: LakeKit) -> None:
    """The sign-in page wears the shared lakehouse chrome (spec §29.18 styling port): the one inline <style> with the
    palette tokens, the brand wordmark and the login card — not a bare unstyled form. The form stays intact."""
    signin = _client(_local_app(kit)).get("/signin", base_url="https://localhost")
    body = signin.get_data(as_text=True)
    assert "<style>" in body and "--color-primary" in body  # the one shared inline style block (tokens + styles.css)
    assert "ll-login-card" in body and "Lakehouse Ops" in body  # the login card + the brand wordmark
    assert 'name="csrf_token"' in body and 'name="password"' in body  # the form itself is unchanged


def test_no_secret_in_rendered_pages(kit: LakeKit, provider: FakeProvider) -> None:
    hf = _client(_hf_app())
    for path in ("/signin", "/auth/login"):
        reply = hf.get(path, base_url="https://localhost", follow_redirects=False)
        body = reply.get_data(as_text=True) + "".join(f"{k}:{v}" for k, v in reply.headers.items())
        assert CLIENT_SECRET not in body
    local = _client(_local_app(kit, env={"HF_TOKEN": "hf_a_secret_token_value_123456"}))
    body = local.get("/signin", base_url="https://localhost").get_data(as_text=True)
    assert "hf_a_secret_token_value_123456" not in body
    assert [path for path, _ in provider.requests] == [DISCOVERY]


def test_hf_login_redirect_uri_is_https_behind_proxy(provider: FakeProvider) -> None:
    """Behind HF's TLS-terminating proxy the in-container request scheme is http; the OAuth redirect_uri must still be
    https or huggingface.co/oauth/authorize rejects the flow with 400. /auth/login pins the callback scheme to https
    regardless of the request scheme (regression: the earlier url_for(_external=True) leaked the http scheme, which the
    test suite missed because every other test uses base_url=https://localhost)."""
    hf = _client(_hf_app())
    reply = hf.get("/auth/login", base_url="http://karstenskyt-ops.hf.space", follow_redirects=False)
    assert reply.status_code == 302
    redirect_uri = parse_qs(urlsplit(str(reply.headers["Location"])).query)["redirect_uri"][0]
    assert redirect_uri == "https://karstenskyt-ops.hf.space/auth/callback"
    assert [path for path, _ in provider.requests] == [DISCOVERY]


def test_local_mode_without_account_cannot_sign_in(kit: LakeKit) -> None:
    client = _client(_local_app(kit))  # no account created
    token = _csrf(client)
    reply = client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    assert reply.status_code == 200 and b"did not match" in reply.data


def test_hf_mode_needs_the_space_variables() -> None:
    with pytest.raises(ValueError, match="OAUTH_CLIENT_ID"):
        create_app(_settings(), mode="hf", env={"LAKEHOUSE_SESSION_SECRET": "x" * 32})


def test_session_secret_required_on_hf() -> None:
    env = {k: v for k, v in HF_ENV.items() if k != "LAKEHOUSE_SESSION_SECRET"}
    with pytest.raises(ValueError, match="LAKEHOUSE_SESSION_SECRET"):  # fail fast, not a random per-process key (S2)
        create_app(_settings(), mode="hf", env=env)


def test_forged_login_id_refused(kit: LakeKit) -> None:
    client = _client(_local_app(kit))
    with client.session_transaction() as prior:
        prior["user"] = "ops"  # a valid-signature cookie with a login_id the server never minted
        prior["login_id"] = "forged-not-in-the-valid-set"
    reply = client.get("/ops/ping", base_url="https://localhost")
    assert reply.status_code == 302 and "/signin" in reply.headers["Location"]


def test_signin_redirects_to_root(kit: LakeKit) -> None:
    """A correct sign-in lands on `/` — the Taipy operator app lives at the root, not under `/ops` (Option 3)."""
    AccountService(kit.storage).create("ops", PASSWORD)
    client = _client(_local_app(kit))
    token = _csrf(client)
    reply = client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    assert reply.status_code == 302 and urlsplit(str(reply.headers["Location"])).path == "/"


def test_signout_is_confirmed_then_revokes(kit: LakeKit) -> None:
    AccountService(kit.storage).create("ops", PASSWORD)
    client = _client(_local_app(kit))
    token = _csrf(client)
    client.post(
        "/signin", data={"username": "ops", "password": PASSWORD, "csrf_token": token}, base_url="https://localhost"
    )
    assert client.get("/ops/ping", base_url="https://localhost").data == b"pong"  # signed in
    # Sign out is a confirmation step, not one click: GET /signout only renders the confirm page and does NOT revoke.
    confirm = client.get("/signout", base_url="https://localhost")
    assert confirm.status_code == 200
    body = confirm.get_data(as_text=True)
    assert 'action="/signout"' in body and 'method="post"' in body and 'name="csrf_token"' in body  # a POST to confirm
    assert "ll-login-card" in body and "Lakehouse Ops" in body  # the shared chrome, not a bare page
    assert client.get("/ops/ping", base_url="https://localhost").data == b"pong"  # still signed in after the GET
    # Only the POST (CSRF-protected) actually signs out.
    out = client.post("/signout", data={"csrf_token": _csrf(client)}, base_url="https://localhost")
    assert out.status_code == 302 and "/signin" in out.headers["Location"]
    assert client.get("/ops/ping", base_url="https://localhost").status_code == 302  # login revoked


def test_the_real_token_exchange_signs_the_operator_in(provider: FakeProvider) -> None:
    """The default `hf_login`: authlib exchanges the code, reads the keys and checks the ID token."""
    client = _client(_hf_app())
    query = _start_sign_in(client)
    assert query["client_id"] == [HF_ENV["OAUTH_CLIENT_ID"]]
    assert query["response_type"] == ["code"] and query["scope"] == ["openid profile"]
    provider.nonce = query["nonce"][0]
    reply = _callback(client, query["state"][0])
    assert reply.status_code == 302 and urlsplit(str(reply.headers["Location"])).path == "/"
    assert client.get("/ops/ping", base_url="https://localhost").data == b"pong"
    assert [path for path, _ in provider.requests] == [DISCOVERY, TOKEN, JWKS]


def test_a_bad_nonce_is_refused(provider: FakeProvider) -> None:
    client = _client(_hf_app())
    query = _start_sign_in(client)
    provider.nonce = "another-nonce"
    with pytest.raises(InvalidClaimError, match="nonce"):
        _callback(client, query["state"][0])
    _assert_signed_out(client)


def test_a_bad_state_is_refused_before_the_token_request(provider: FakeProvider) -> None:
    client = _client(_hf_app())
    query = _start_sign_in(client)
    provider.nonce = query["nonce"][0]
    with pytest.raises(MismatchingStateError):
        _callback(client, "another-state")
    _assert_signed_out(client)
    assert [path for path, _ in provider.requests] == [DISCOVERY]


def test_a_foreign_audience_is_refused(provider: FakeProvider) -> None:
    """An ID token for another client is refused. authlib 1.9 accepts a foreign `aud` when `azp` is the client id,
    so the token of this test has no `azp`."""
    client = _client(_hf_app())
    query = _start_sign_in(client)
    provider.nonce = query["nonce"][0]
    provider.claims = {"aud": "another-client"}
    with pytest.raises(MissingClaimError, match="azp"):
        _callback(client, query["state"][0])
    _assert_signed_out(client)


@pytest.mark.parametrize(
    "path",
    [pytest.param(DISCOVERY, id="discovery"), pytest.param(TOKEN, id="token"), pytest.param(JWKS, id="keys")],
)
def test_each_request_of_the_sign_in_has_the_timeouts(provider: FakeProvider, path: str) -> None:
    """Each HTTP call has explicit timeouts (connect, read). authlib sends a request with no timeout, unless the
    client sets one for all its requests."""
    client = _client(_hf_app())
    query = _start_sign_in(client)
    provider.nonce = query["nonce"][0]
    assert _callback(client, query["state"][0]).status_code == 302
    assert [timeout for requested, timeout in provider.requests if requested == path] == [(10, 30)]


_AUTHLIB_VERSION = re.compile(r'(?<=^name = "authlib"\nversion = ")[^"]+', re.MULTILINE)


def _authlib_line_problem(lock_text: str) -> str | None:
    """None when the lock holds authlib and each of its versions is of the 1.9 line: the line that the sign-in tests
    and the check of the HF Space ran on. Otherwise the text that names the check to do before a deploy to HF."""
    versions = sorted({str(p["version"]) for p in tomllib.loads(lock_text)["package"] if p["name"] == "authlib"})
    if versions and all(version.startswith("1.9.") for version in versions):
        return None
    return (
        f"v2/uv.lock holds authlib {', '.join(versions) or 'in no version'}, not 1.9. authlib 1.10 sends the client "
        "secret in another form and checks the issuer. Before a deploy to HF, do the check of v2/docs/ops/deploy.md: "
        "the characters of the client secret, and the value of the Space variable OPENID_PROVIDER_URL. Then change "
        "this test in the same commit."
    )


def _lock() -> Path:
    return V2_ROOT / "uv.lock"


def test_the_lock_holds_the_authlib_line_that_was_checked() -> None:
    problem = _authlib_line_problem(_lock().read_text(encoding="utf-8"))
    assert problem is None, problem


def test_authlib_1_10_in_the_lock_names_the_check(tmp_path: Path) -> None:
    planted, count = _AUTHLIB_VERSION.subn("1.10.0", _lock().read_text(encoding="utf-8"))
    assert count == 1
    copy = tmp_path / "uv.lock"
    copy.write_text(planted, encoding="utf-8")
    problem = _authlib_line_problem(copy.read_text(encoding="utf-8"))
    assert problem is not None
    for text in ("1.10.0", "v2/docs/ops/deploy.md", "client secret", "OPENID_PROVIDER_URL"):
        assert text in problem
