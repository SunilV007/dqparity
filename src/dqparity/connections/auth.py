"""Signing in to SQL Server: Microsoft Entra tokens and SQL logins."""

from __future__ import annotations

import base64
import binascii
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from ..errors import ConfigError, ConnectionFailed, LoginFailed, mask_values
from ..platforms import detect, read_secret

Auth = Mapping[str, Any] | Literal["entra"]

_RESOURCE = "https://database.windows.net/"
_EARLY = 300  # seconds before expiry at which a cached token is replaced


@dataclass(frozen=True)
class _Token:
    value: str = field(repr=False)
    expires_at: float = 0.0  # seconds since 1970; 0 means unknown, so it isn't reused


_tokens: dict[tuple[Any, ...], _Token] = {}


def sql_token(auth: Auth) -> str | None:
    """An Entra token for SQL Server, or None when `auth` is a SQL login."""
    if auth == "entra":
        return notebook_token(_RESOURCE) if detect().name == "fabric" else _cached(("entra",), _own_token)
    if "access_token" in auth:
        return read_secret(auth["access_token"])
    if "client_id" in auth:
        return _service_principal(auth["tenant_id"], auth["client_id"], auth["client_secret"])
    if "fabric_connection" in auth:
        data = _fabric_credential(auth["fabric_connection"])
        if _login_from(data):
            return None
        return _token_from(data, auth["fabric_connection"])
    if "user" in auth:
        return None
    raise ConfigError(
        "This auth setting isn't recognised. Use entra, {user, password}, {tenant_id, client_id, client_secret}, "
        "{access_token} or {fabric_connection}."
    )


def sql_login(auth: Auth) -> tuple[str, str] | None:
    """User and password, or None when `auth` signs in with a token."""
    if auth == "entra":
        return None
    if "user" in auth:
        return auth["user"], read_secret(auth["password"])
    if "fabric_connection" in auth:
        return _login_from(_fabric_credential(auth["fabric_connection"]))
    return None


def notebook_token(audience: str) -> str:
    """A token of whoever runs the Fabric notebook. "pbi" is for Fabric's own API, "storage" for OneLake."""
    return _cached(("notebook", audience), lambda: _fabric_token(audience))


def _cached(key: tuple[Any, ...], fetch: Any) -> str:
    token = _tokens.get(key)
    if token is None or token.expires_at - _EARLY <= time.time():
        token = _tokens[key] = fetch()
    return token.value


def _own_token() -> _Token:
    """A token for SQL Server, for whoever runs the script or the notebook outside Fabric."""
    try:
        from azure.identity import DefaultAzureCredential
    except ImportError:
        raise ConfigError(
            "auth: entra needs Fabric or the azure-identity package. Install it, or set auth to {user, password}, "
            "{tenant_id, client_id, client_secret}, {access_token} or {fabric_connection}."
        ) from None
    try:
        token = DefaultAzureCredential().get_token(f"{_RESOURCE}.default")
    except Exception as error:
        raise ConnectionFailed(f"Couldn't get a Microsoft Entra token. Sign in and try again. ({error})") from None
    return _Token(token.token, token.expires_on)


def _fabric_token(audience: str) -> _Token:
    import notebookutils

    try:
        value = notebookutils.credentials.getToken(audience)
    except Exception as error:
        first_line = next(iter(str(error).splitlines()), "")
        reason = f"({type(error).__name__}: {mask_values(first_line)})"
        if audience == _RESOURCE:
            raise ConnectionFailed(
                "Fabric gave no token for SQL. The notebook may run as an identity without access, or in a mode "
                "without a user. Run it as a user with access, or set auth to {user, password}, {tenant_id, "
                f"client_id, client_secret}}, {{access_token}} or {{fabric_connection}}. {reason}"
            ) from None
        raise ConnectionFailed(
            "Fabric gave no token for its own services. The notebook may run in a mode without a user. "
            f"Run it as a user with access to this workspace. {reason}"
        ) from None
    return _Token(value, _expiry(value))


def _expiry(jwt: str) -> float:
    """When a token says it expires, or 0 when it doesn't say."""
    try:
        payload = jwt.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        return float(claims["exp"])
    except (IndexError, KeyError, TypeError, ValueError, binascii.Error):
        return 0.0


def _service_principal(tenant: str, client_id: str, secret: Mapping[str, str]) -> str:
    key = ("service_principal", tenant, client_id, tuple(sorted(secret.items())))
    return _cached(key, lambda: _request_token(tenant, client_id, read_secret(secret)))


def _request_token(tenant: str, client_id: str, secret: str) -> _Token:
    url = f"https://login.microsoftonline.com/{urllib.parse.quote(tenant)}/oauth2/v2.0/token"
    form = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": secret,
        "scope": f"{_RESOURCE}.default",
    }
    started = time.time()
    try:
        with urllib.request.urlopen(url, urllib.parse.urlencode(form).encode(), timeout=60) as response:
            reply = json.load(response)
        return _Token(reply["access_token"], started + float(reply["expires_in"]))
    except urllib.error.HTTPError as error:
        reason = _refusal(error).replace(secret, "***")
        kind = LoginFailed if error.code in (400, 401, 403) else ConnectionFailed
        raise kind(
            f"Sign-in failed for the service principal {client_id}. "
            f"Check tenant_id, client_id and the secret. ({reason})"
        ) from None
    except (OSError, ValueError, KeyError) as error:
        raise ConnectionFailed(
            f"Couldn't get a token from login.microsoftonline.com. Check the network. ({type(error).__name__})"
        ) from None


def _refusal(error: urllib.error.HTTPError) -> str:
    """The first line of why the sign-in service said no."""
    try:
        return json.load(error)["error_description"].splitlines()[0]
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return f"HTTP {error.code}"


def linked_connection(link_id: str) -> str | None:
    """The ID of the connection behind a notebook's own ID for it, or None when it isn't such an ID."""
    try:
        import notebookutils

        return notebookutils.connections.getCredential(link_id).get("datasourceId") or None
    except Exception:  # not on Fabric, or no connection of this notebook has this ID
        return None


def _fabric_credential(connection_id: str) -> dict[str, str]:
    """The values stored in a Fabric connection, with lower-case names."""
    if detect().name != "fabric":
        raise ConfigError("auth: {fabric_connection: ...} only works on Fabric. Use another auth setting here.")
    import notebookutils

    try:
        credential = notebookutils.connections.getCredential(connection_id)["credential"]
        return {item["name"].lower(): item["value"] for item in json.loads(credential)["credentialData"]}
    except Exception as error:
        # The error's text could quote the credential, so only its type is shown.
        if "Artifact Connection" in str(error) and "does not exist" in str(error):
            raise ConfigError(
                "A notebook can't read this Fabric connection's sign-in by its name or usual ID, because every "
                "notebook gets its own ID for it. In the notebook's Connections pane, connect it under Global "
                "permissions, choose Copy ID in its menu, and use that ID as fabric_connection. If it isn't listed, "
                "its setting that lets notebooks use it is off. driver: pipeline reads through a fabric_connection "
                "without this."
            ) from None
        raise ConfigError(
            f"Couldn't read the sign-in stored in the Fabric connection {connection_id}. A notebook can't read it for "
            "OAuth 2.0 or for a connection through a gateway, before the connection is added in the notebook's "
            "Connections pane, or while the connection's setting that lets notebooks use it is off. Also check the id "
            "and that you have access. "
            f"driver: pipeline reads through a fabric_connection without it. ({type(error).__name__})"
        ) from None


def _first(data: Mapping[str, str], *names: str) -> str | None:
    return next((data[name] for name in names if data.get(name)), None)


def _login_from(data: Mapping[str, str]) -> tuple[str, str] | None:
    user = _first(data, "username", "user")
    # Some servers have users without a password, and Fabric then leaves it out.
    return (user, data.get("password") or "") if user else None


def _token_from(data: Mapping[str, str], connection_id: str) -> str:
    token = _first(data, "accesstoken")
    if token:
        return token
    tenant = _first(data, "tenantid")
    client_id = _first(data, "serviceprincipalclientid", "serviceprincipalid", "clientid")
    secret = _first(data, "serviceprincipalsecret", "serviceprincipalkey", "clientsecret")
    if tenant and client_id and secret:
        key = ("fabric_connection", connection_id)
        return _cached(key, lambda: _request_token(tenant, client_id, secret))
    raise ConfigError(
        f"The Fabric connection {connection_id} holds {', '.join(sorted(data)) or 'nothing'}, which a notebook can't "
        "sign in with. Use one with a user name and password or a service principal, or set driver: pipeline on a "
        "fabric_connection, which reads through the connection itself."
    )
