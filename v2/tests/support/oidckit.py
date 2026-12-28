"""A synthetic OpenID Connect provider for the sign-in tests: a helper module, not a test.

`FakeProvider.send` stands in place of the transport of `requests`, so the real authlib client runs its discovery,
its token exchange and its check of the ID token, and no request leaves the test. Each test process makes one RSA
key; no key is in the repository. Each name, token and claim is synthetic.
"""

from __future__ import annotations

import functools
import io
import json
import time
from typing import Any, Final
from urllib.parse import urlsplit

import requests
from joserfc import jwt
from joserfc.jwk import RSAKey

__all__ = ["AUTHORIZE", "DISCOVERY", "ISSUER", "JWKS", "TOKEN", "FakeProvider"]

ISSUER: Final = "https://huggingface.co"
DISCOVERY: Final = "/.well-known/openid-configuration"
AUTHORIZE: Final = "/oauth/authorize"
TOKEN: Final = "/oauth/token"  # noqa: S105 - the path of an endpoint
JWKS: Final = "/oauth/jwks"

_LIFETIME_S: Final = 3600


@functools.cache
def _key() -> RSAKey:
    """The signing key of this test process."""
    return RSAKey.generate_key(2048, auto_kid=True)


class FakeProvider:
    """The provider at `ISSUER` for one client. `nonce` is the nonce claim of the next ID token, and `claims` replace
    its default claims. `requests` holds, for each request, its path and the timeout that reached the transport."""

    def __init__(self, *, client_id: str) -> None:
        self.client_id = client_id
        self.nonce: str | None = None
        self.claims: dict[str, Any] = {}
        self.requests: list[tuple[str, object]] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        """The answer of the provider, in place of `requests.adapters.HTTPAdapter.send`."""
        url = str(request.url)
        target = urlsplit(url)
        if f"{target.scheme}://{target.netloc}" != ISSUER or target.path not in (DISCOVERY, TOKEN, JWKS):
            raise AssertionError(f"a request left the synthetic provider: {url}")
        self.requests.append((target.path, kwargs.get("timeout")))
        if target.path == DISCOVERY:
            body = self._discovery()
        elif target.path == JWKS:
            body = {"keys": [_key().as_dict(private=False)]}
        elif request.method != "POST":
            raise AssertionError(f"the token endpoint accepts a POST only, not {request.method}")
        else:
            body = self._token()
        response = requests.Response()
        response.status_code = 200
        response.url = url
        response.request = request
        response.headers["Content-Type"] = "application/json"
        response.raw = io.BytesIO(json.dumps(body).encode())
        return response

    def _discovery(self) -> dict[str, Any]:
        return {
            "issuer": ISSUER,
            "authorization_endpoint": ISSUER + AUTHORIZE,
            "token_endpoint": ISSUER + TOKEN,
            "jwks_uri": ISSUER + JWKS,
            "id_token_signing_alg_values_supported": ["RS256"],
        }

    def _token(self) -> dict[str, Any]:
        now = int(time.time())
        claims: dict[str, Any] = {
            "iss": ISSUER,
            "sub": "synthetic-user",
            "aud": self.client_id,
            "iat": now,
            "exp": now + _LIFETIME_S,
            "nonce": self.nonce,
            "preferred_username": "alice",
        }
        claims.update(self.claims)
        key = _key()
        return {
            "access_token": "fake-access-token",
            "token_type": "Bearer",
            "expires_in": _LIFETIME_S,
            "id_token": jwt.encode({"alg": "RS256", "kid": key.kid}, claims, key),
        }
