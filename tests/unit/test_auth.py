import base64
import io
import json
import sys
import time
import urllib.error
import urllib.parse
from email.message import Message
from types import ModuleType, SimpleNamespace

import pytest

from dqparity.connections import auth
from dqparity.errors import ConfigError, ConnectionFailed, LoginFailed

SPN = {"tenant_id": "tenant", "client_id": "app", "client_secret": {"env": "LP_CLIENT_SECRET"}}


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    auth._tokens.clear()
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setitem(sys.modules, "notebookutils", None)
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    monkeypatch.setenv("LP_CLIENT_SECRET", "very-secret")


def jwt(expires_in):
    claims = base64.urlsafe_b64encode(json.dumps({"exp": time.time() + expires_in}).encode()).decode().rstrip("=")
    return f"header.{claims}.signature"


def fabric(monkeypatch, tokens=(), credential=None):
    issued = iter(tokens)
    fake = ModuleType("notebookutils")
    stored = {"credential": json.dumps({"credentialData": credential or []})}
    fake.__dict__.update(
        runtime=SimpleNamespace(context={}),
        credentials=SimpleNamespace(getToken=lambda audience: next(issued)),
        connections=SimpleNamespace(getCredential=lambda connection_id: stored),
    )
    monkeypatch.setitem(sys.modules, "notebookutils", fake)


def test_fabric_token_is_cached_until_five_minutes_before_it_expires(monkeypatch):
    soon, later = jwt(200), jwt(3600)
    fabric(monkeypatch, tokens=[soon, later])
    assert auth.sql_token("entra") == soon
    assert auth.sql_token("entra") == later  # the first was too close to expiry to reuse
    assert auth.sql_token("entra") == later


def test_a_token_without_an_expiry_is_not_reused(monkeypatch):
    fabric(monkeypatch, tokens=["opaque-1", "opaque-2"])
    assert [auth.sql_token("entra"), auth.sql_token("entra")] == ["opaque-1", "opaque-2"]


def test_entra_without_fabric_or_azure_identity_lists_the_other_forms():
    with pytest.raises(ConfigError, match=r"client_secret.*access_token.*fabric_connection"):
        auth.sql_token("entra")


def test_entra_uses_azure_identity(monkeypatch):
    scopes = []

    class Credential:
        def get_token(self, scope):
            scopes.append(scope)
            return SimpleNamespace(token="azure-token", expires_on=time.time() + 3600)

    fake = ModuleType("azure.identity")
    fake.__dict__.update(DefaultAzureCredential=Credential)
    monkeypatch.setitem(sys.modules, "azure.identity", fake)
    assert auth.sql_token("entra") == auth.sql_token("entra") == "azure-token"
    assert scopes == ["https://database.windows.net/.default"]


def test_access_token(monkeypatch):
    monkeypatch.setenv("LP_TOKEN", "given-token")
    setting = {"access_token": {"env": "LP_TOKEN"}}
    assert auth.sql_token(setting) == "given-token"
    assert auth.sql_login(setting) is None


def test_sql_login(monkeypatch):
    setting = {"user": "reader", "password": {"env": "LP_CLIENT_SECRET"}}
    assert auth.sql_login(setting) == ("reader", "very-secret")
    assert auth.sql_token(setting) is None
    assert auth.sql_login("entra") is None


def test_service_principal_token(monkeypatch):
    requests = []

    def urlopen(url, data, timeout):
        requests.append((url, urllib.parse.parse_qs(data.decode())))
        return io.BytesIO(json.dumps({"access_token": "spn-token", "expires_in": 3599}).encode())

    monkeypatch.setattr(auth.urllib.request, "urlopen", urlopen)
    assert auth.sql_token(SPN) == auth.sql_token(SPN) == "spn-token"
    assert auth.sql_login(SPN) is None
    ((url, form),) = requests
    assert url == "https://login.microsoftonline.com/tenant/oauth2/v2.0/token"
    assert form["client_secret"] == ["very-secret"]
    assert form["scope"] == ["https://database.windows.net/.default"]


def test_refused_service_principal_keeps_the_secret_out(monkeypatch):
    def urlopen(url, data, timeout):
        body = json.dumps({"error_description": "AADSTS7000215: Invalid secret very-secret.\r\nTrace ID: 1"})
        raise urllib.error.HTTPError(url, 401, "Unauthorized", Message(), io.BytesIO(body.encode()))

    monkeypatch.setattr(auth.urllib.request, "urlopen", urlopen)
    with pytest.raises(LoginFailed, match="AADSTS7000215") as caught:
        auth.sql_token(SPN)
    assert "very-secret" not in str(caught.value)
    assert "Trace ID" not in str(caught.value)
    assert caught.value.__suppress_context__


def test_a_broken_sign_in_service_is_not_a_refusal(monkeypatch):
    def urlopen(url, data, timeout):
        raise urllib.error.HTTPError(url, 503, "Unavailable", Message(), io.BytesIO(b""))

    monkeypatch.setattr(auth.urllib.request, "urlopen", urlopen)
    with pytest.raises(ConnectionFailed) as caught:
        auth.sql_token(SPN)
    assert not isinstance(caught.value, LoginFailed)


def test_unreachable_sign_in_service(monkeypatch):
    def urlopen(url, data, timeout):
        raise urllib.error.URLError("no route")

    monkeypatch.setattr(auth.urllib.request, "urlopen", urlopen)
    with pytest.raises(ConnectionFailed, match="Check the network"):
        auth.sql_token(SPN)


def test_fabric_connection_with_a_login(monkeypatch):
    fabric(monkeypatch, credential=[{"name": "username", "value": "u"}, {"name": "password", "value": "p"}])
    setting = {"fabric_connection": "id"}
    assert auth.sql_login(setting) == ("u", "p")
    assert auth.sql_token(setting) is None


def test_fabric_connection_with_a_token(monkeypatch):
    fabric(monkeypatch, credential=[{"name": "accessToken", "value": "stored"}])
    setting = {"fabric_connection": "id"}
    assert auth.sql_token(setting) == "stored"
    assert auth.sql_login(setting) is None


def test_fabric_connection_with_a_service_principal(monkeypatch):
    fabric(
        monkeypatch,
        credential=[
            {"name": "tenantId", "value": "t"},
            {"name": "servicePrincipalClientId", "value": "c"},
            {"name": "servicePrincipalSecret", "value": "s"},
        ],
    )
    monkeypatch.setattr(auth, "_request_token", lambda *given: auth._Token("-".join(given), time.time() + 3600))
    assert auth.sql_token({"fabric_connection": "id"}) == "t-c-s"


def test_fabric_connection_that_cannot_sign_in_names_what_it_holds(monkeypatch):
    fabric(monkeypatch, credential=[{"name": "key", "value": "do-not-show"}])
    with pytest.raises(ConfigError, match="holds key") as caught:
        auth.sql_token({"fabric_connection": "id"})
    assert "do-not-show" not in str(caught.value)


def test_fabric_connection_needs_fabric():
    with pytest.raises(ConfigError, match="only works on Fabric"):
        auth.sql_token({"fabric_connection": "id"})


def test_unknown_auth():
    with pytest.raises(ConfigError, match="isn't recognised"):
        auth.sql_token({"kerberos": True})


def test_token_repr_hides_the_value():
    assert "abc" not in repr(auth._Token("abc", 1.0))


def test_a_fabric_token_failure_is_explained(monkeypatch):
    def refuse(audience):
        raise RuntimeError("no token for this identity\nat com.microsoft.Internal")

    fabric(monkeypatch)
    sys.modules["notebookutils"].__dict__["credentials"] = SimpleNamespace(getToken=refuse)
    with pytest.raises(ConnectionFailed, match="Fabric gave no token for SQL") as caught:
        auth.sql_token("entra")
    message = str(caught.value)
    assert "RuntimeError: no token for this identity" in message and "client_secret" in message
    assert "com.microsoft" not in message
    assert caught.value.__suppress_context__


def test_a_connection_that_is_not_added_to_the_notebook_says_so(monkeypatch):
    def refuse(connection_id):
        raise RuntimeError('{"code":"Param1","message":"Artifact Connection 1234 does not exist."} do-not-show')

    fabric(monkeypatch)
    sys.modules["notebookutils"].__dict__["connections"] = SimpleNamespace(getCredential=refuse)
    with pytest.raises(ConfigError, match=r"every notebook gets its own ID.*Connections pane.*Copy ID") as caught:
        auth.sql_login({"fabric_connection": "id"})
    assert "do-not-show" not in str(caught.value)


def test_a_user_without_a_password_can_sign_in(monkeypatch):
    fabric(monkeypatch, credential=[{"name": "username", "value": "reader"}, {"name": "password", "value": ""}])
    assert auth.sql_login({"fabric_connection": "id"}) == ("reader", "")
    fabric(monkeypatch, credential=[{"name": "username", "value": "reader"}])  # what Fabric really answers
    assert auth.sql_login({"fabric_connection": "id"}) == ("reader", "")


def test_the_connection_behind_a_notebooks_own_id(monkeypatch):
    def answer(connection_id):
        if connection_id != "link":
            raise RuntimeError("Artifact Connection does not exist")
        return {"datasourceId": "the connection", "credential": "{}"}

    assert auth.linked_connection("link") is None  # not on Fabric
    fabric(monkeypatch)
    sys.modules["notebookutils"].__dict__["connections"] = SimpleNamespace(getCredential=answer)
    assert auth.linked_connection("link") == "the connection"
    assert auth.linked_connection("other") is None


def test_a_sign_in_that_cannot_be_read_says_why(monkeypatch):
    def refuse(connection_id):
        raise RuntimeError("password=do-not-show")

    fabric(monkeypatch)
    sys.modules["notebookutils"].__dict__["connections"] = SimpleNamespace(getCredential=refuse)
    with pytest.raises(ConfigError) as caught:
        auth.sql_login({"fabric_connection": "id"})
    message = str(caught.value)
    for reason in ("OAuth 2.0", "gateway", "Connections pane", "lets notebooks use it", "driver: pipeline"):
        assert reason in message
    assert "do-not-show" not in message
