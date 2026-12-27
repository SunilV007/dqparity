import base64
import http.client
import json
import sys
import urllib.error
from datetime import UTC, datetime
from types import ModuleType, SimpleNamespace

import pytest

from dqparity.connections import fabric
from dqparity.errors import ConfigError, ConnectionFailed

API = "https://api.fabric.microsoft.com/v1/"
ID = "01234567-89ab-cdef-0123-456789abcdef"


def answer(body=None, status=200, **headers):
    raw = body if isinstance(body, bytes) else b"" if body is None else json.dumps(body).encode()
    return status, {name.replace("_", "-"): value for name, value in headers.items()}, raw


class Web:
    """Answers requests in order, or by a function, and remembers them. Sleeping only moves the clock."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.sent = []
        self.slept = []
        self.now = 0.0

    def send(self, method, url, headers, body):
        self.sent.append((method, url, headers, None if body is None else json.loads(body)))
        next_answer = self.answers.pop(0)
        if isinstance(next_answer, BaseException):
            raise next_answer
        return next_answer

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds

    def clock(self):
        return self.now


@pytest.fixture(autouse=True)
def notebook(monkeypatch):
    fake = ModuleType("notebookutils")
    context = {"currentWorkspaceId": "ws", "defaultLakehouseId": "lh", "defaultLakehouseWorkspaceId": "lhws"}
    fake.__dict__["runtime"] = SimpleNamespace(context=context)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setitem(sys.modules, "notebookutils", fake)
    monkeypatch.setattr(fabric, "notebook_token", lambda audience: f"token-{audience}")
    return context


def make(web):
    return fabric.Fabric(web.send, web.sleep, web.clock)


def connection(name, number=ID, kind="SQL", connectivity="ShareableCloud"):
    return {
        "id": number,
        "displayName": name,
        "connectivityType": connectivity,
        "connectionDetails": {"type": kind, "path": "server;database"},
    }


@pytest.mark.parametrize(
    ("connectivity", "gateway"),
    [
        ("ShareableCloud", False),
        ("PersonalCloud", False),
        ("OnPremisesGateway", True),
        ("OnPremisesGatewayPersonal", True),
        ("VirtualNetworkGateway", True),
    ],
)
def test_a_gateway_is_told_by_the_kind_and_not_by_its_id(connectivity, gateway):
    # Fabric's answer for an ordinary cloud connection names a gatewayId as well.
    assert fabric._connection({**connection("a", connectivity=connectivity), "gatewayId": ID}).gateway is gateway


def test_outside_fabric(monkeypatch):
    monkeypatch.setitem(sys.modules, "notebookutils", None)
    with pytest.raises(ConfigError, match="only works in a Microsoft Fabric notebook"):
        fabric.Fabric()


def test_context_of_the_notebook(notebook):
    made = make(Web())
    assert (made.workspace, made.lakehouse, made.lakehouse_workspace) == ("ws", "lh", "lhws")
    notebook.clear()
    notebook["currentWorkspaceId"] = "ws"
    made = make(Web())
    assert (made.lakehouse, made.lakehouse_workspace) == (None, "ws")


def test_a_connection_by_id_and_requests_say_nothing_about_the_user():
    web = Web(answer(connection("Shop", connectivity="OnPremisesGateway")))
    found = make(web).connection(ID)
    assert found == fabric.FabricConnection(ID, "Shop", "SQL", "server;database", True)
    method, url, headers, _ = web.sent[0]
    assert (method, url) == ("GET", f"{API}connections/{ID}")
    assert headers == {"Authorization": "Bearer token-pbi", "User-Agent": "dqparity"}


def test_a_connection_by_name_over_several_pages():
    web = Web(
        answer({"value": [connection("Other")], "continuationToken": "a b/="}),
        answer({"value": [connection("shop")], "continuationUri": f"{API}connections?next=3"}),
        answer({"value": []}),
    )
    assert make(web).connection("Shop").name == "shop"
    assert [url for _, url, _, _ in web.sent] == [
        f"{API}connections",
        f"{API}connections?continuationToken=a%20b%2F%3D",
        f"{API}connections?next=3",
    ]


def test_an_address_for_the_next_page_outside_fabric_is_not_followed():
    web = Web(answer({"value": [], "continuationUri": "https://example.com/next"}))
    with pytest.raises(ConnectionFailed, match="unexpected address"):
        make(web).connection("Shop")


@pytest.mark.parametrize(
    ("values", "message"),
    [([], "no Fabric connection named Shop"), ([connection("Shop"), connection("Shop")], "2 Fabric connections are")],
)
def test_a_connection_name_that_is_not_one_connection(values, message):
    with pytest.raises(ConfigError, match=message):
        make(Web(answer({"value": values}))).connection("Shop")


def test_429_waits_as_long_as_retry_after_says_also_for_a_post():
    web = Web(answer(status=429, retry_after="17"), answer(status=202, location=f"{API}x/jobs/instances/run1"))
    assert make(web).start("p", {"items": []}) == "run1"
    assert web.slept == [17.0]
    assert web.sent[1][3] == {"executionData": {"parameters": {"items": []}}}


def test_429_is_not_waited_for_ever():
    web = Web(*[answer(status=429, retry_after="400")] * 4)
    with pytest.raises(ConnectionFailed, match="HTTP 429"):
        make(web).connection(ID)
    assert web.slept == [400.0] * 3


@pytest.mark.parametrize(
    "broken",
    [answer(status=503), urllib.error.URLError("down"), TimeoutError(), http.client.IncompleteRead(b"")],
)
def test_reads_are_tried_again(broken):
    web = Web(broken, broken, answer(connection("Shop")))
    assert make(web).connection(ID).name == "Shop"
    assert web.slept == [2.0, 4.0]


@pytest.mark.parametrize("broken", [answer(status=502), urllib.error.URLError("down"), TimeoutError()])
def test_a_run_is_never_started_twice(broken):
    web = Web(broken, answer(status=202, location="x/run2"))
    with pytest.raises(ConnectionFailed):
        make(web).start("p", {})
    assert len(web.sent) == 1


def test_reads_give_up():
    web = Web(*[answer(status=500)] * 5)
    with pytest.raises(ConnectionFailed, match="HTTP 500"):
        make(web).connection(ID)
    assert web.slept == [2.0, 4.0, 8.0, 16.0]


@pytest.mark.parametrize(
    ("status", "kind", "message"),
    [
        (401, ConnectionFailed, "didn't accept the notebook's sign-in"),
        (403, ConfigError, "needs the Contributor role"),
        (404, ConfigError, "Check that it exists"),
        (400, ConnectionFailed, "HTTP 400"),
    ],
)
def test_refusals_say_what_to_do_and_show_only_the_code(status, kind, message):
    body = {"errorCode": "SomeCode", "message": "password=secret"}
    with pytest.raises(kind, match=message) as raised:
        make(Web(answer(body, status))).start("p", {})
    assert "SomeCode" in str(raised.value) and "secret" not in str(raised.value)


def item(number="i1", name="dqparity_query_1", description=None):
    return {"id": number, "displayName": name, "type": "DataPipeline", "description": description}


def described(definition):
    web = Web(answer({"value": []}), answer(status=201), answer({"value": [item()]}), answer(), answer())
    make(web).pipeline("dqparity_query_1", definition)
    return web.sent[1][3]["description"], web


def test_a_new_pipeline_is_created():
    definition = {"properties": {"activities": []}}
    description, web = described(definition)
    assert description.startswith("Made by dqparity. Definition ")
    method, url, _, body = web.sent[1]
    assert (method, url, body["type"]) == ("POST", f"{API}workspaces/ws/items", "DataPipeline")
    payload = body["definition"]["parts"][0]["payload"]
    assert json.loads(base64.b64decode(payload)) == definition


def test_an_unchanged_pipeline_is_used_as_it_is():
    description, _ = described({"a": 1})
    web = Web(answer({"value": [item(description=description)]}))
    assert make(web).pipeline("dqparity_query_1", {"a": 1}) == "i1"
    assert len(web.sent) == 1


def test_a_changed_pipeline_is_updated_and_waited_for():
    web = Web(
        answer({"value": [item(description="old")]}),
        answer(status=202, location=f"{API}operations/o1", retry_after="30"),
        answer({"status": "Running"}),
        answer({"status": "Succeeded"}),
        answer(),
    )
    assert make(web).pipeline("dqparity_query_1", {"a": 2}) == "i1"
    assert web.sent[1][1] == f"{API}workspaces/ws/items/i1/updateDefinition"
    assert web.sent[4][0] == "PATCH" and web.slept == [10.0, 10.0]


@pytest.mark.parametrize(
    "lost",
    [answer({"errorCode": "ItemDisplayNameAlreadyInUse"}, 400), urllib.error.URLError("down"), answer(status=500)],
)
def test_someone_else_creates_the_pipeline_at_the_same_moment(lost):
    description, _ = described({"a": 1})
    web = Web(answer({"value": []}), lost, answer({"value": [item("theirs", description=description)]}))
    assert make(web).pipeline("dqparity_query_1", {"a": 1}) == "theirs"
    assert [method for method, *_ in web.sent] == ["GET", "POST", "GET"]


def test_a_name_that_is_not_free_yet_is_waited_for():
    description, _ = described({"a": 1})
    web = Web(
        answer({"value": []}),
        answer({"errorCode": "ItemDisplayNameNotAvailableYet"}, 400),
        answer(status=201),
        answer({"value": [item(description=description)]}),
    )
    assert make(web).pipeline("dqparity_query_1", {"a": 1}) == "i1"
    assert web.slept == [10.0]


@pytest.mark.parametrize(
    ("body", "status", "message"),
    [
        ({"errorCode": "InsufficientPrivileges"}, 403, "Contributor role or higher in the workspace"),
        (
            {"errorCode": "RequestValidationFailed", "message": "User does not have access to the connection used."},
            400,
            "You must be a user of the connection",
        ),
    ],
)
def test_no_right_to_create_the_pipeline(body, status, message):
    web = Web(answer({"value": []}), answer(body, status), answer({"value": []}))
    with pytest.raises((ConfigError, ConnectionFailed), match=message):
        make(web).pipeline("dqparity_query_1", {})


def test_runs_newest_first_and_state():
    web = Web(
        answer({"value": [{"id": "a", "startTimeUtc": "2026-01-01"}, {"id": "b", "startTimeUtc": "2026-02-01"}]}),
        answer({"status": "Failed", "failureReason": {"message": "why"}}),
    )
    made = make(web)
    assert [run["id"] for run in made.runs("p", "other")] == ["b", "a"]
    assert web.sent[0][1] == f"{API}workspaces/other/items/p/jobs/instances"
    assert made.run_state("p", "a") == ("Failed", "why")


def test_every_page_of_activities():
    web = Web(
        answer({"value": [{"n": 1}], "continuationToken": "t"}),
        answer(status=503),
        answer({"value": [{"n": 2}], "continuationToken": None}),
    )
    since = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert make(web).activities("run1", since, since) == [{"n": 1}, {"n": 2}]
    assert web.sent[0][3]["lastUpdatedAfter"] == "2026-01-02T03:04:05Z"
    assert web.sent[2][3]["continuationToken"] == "t"


def test_files_of_the_default_lakehouse():
    web = Web(answer(b"data"), answer(), answer({"error": {"code": "PathNotFound"}}, 404))
    made = make(web)
    assert made.read_file("dqparity/a b/x.json") == b"data"
    made.delete("dqparity/a")
    made.delete("dqparity/gone")
    url = "https://onelake.dfs.fabric.microsoft.com/lhws/lh/Files/dqparity/"
    assert web.sent[0][1] == url + "a%20b/x.json"
    assert web.sent[1][:2] == ("DELETE", url + "a?recursive=true")
    assert web.sent[0][2]["Authorization"] == "Bearer token-storage"


@pytest.mark.parametrize("path", ["", "/", "a/../..", "a//b"])
def test_files_stay_below_files(path):
    with pytest.raises(ValueError, match="not a path"):
        make(Web()).delete(path)


def test_files_need_a_default_lakehouse(notebook):
    del notebook["defaultLakehouseId"]
    with pytest.raises(ConfigError, match="no default lakehouse"):
        make(Web()).read_file("x")


def test_items_by_type_and_name():
    web = Web(answer({"value": [item("1", "Load"), item("2", "load")]}), answer({"value": []}))
    made = make(web)
    assert made.item("DataPipeline", "load") == "2"
    assert made.item("Lakehouse", "x", "other") is None
    assert web.sent[1][1] == f"{API}workspaces/other/items?type=Lakehouse"
