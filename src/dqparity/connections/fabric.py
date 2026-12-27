"""The few calls of Fabric's REST API that dqparity needs."""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from ..errors import ConfigError, ConnectionFailed
from ..platforms import detect
from .auth import notebook_token

_API = "https://api.fabric.microsoft.com/v1/"
_ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
_AGENT = "dqparity"
_BROKEN_WAITS = (2.0, 4.0, 8.0, 16.0)  # before each new try after a 5xx or a broken connection
_THROTTLE_LIMIT = 900.0  # seconds that one request waits out 429 answers in all
_OPERATION_LIMIT = 300.0  # seconds that creating or updating a pipeline may take
_GUID = re.compile(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
_NAME_TAKEN = "ItemDisplayNameAlreadyInUse"
_NAME_NOT_FREE_YET = "ItemDisplayNameNotAvailableYet"  # an item of this name was deleted a moment ago

_CONNECTION_ACCESS = "You must be a user of the connection: ask its owner to share it with you."
_VIEW_ACCESS = "You need access to the workspace, at least as Viewer."
_WRITE_ACCESS = "Creating and changing a pipeline needs the Contributor role or higher in the workspace."
_RUN_ACCESS = "Running a pipeline needs the Contributor role or higher in the workspace, and access to its connection."
_FILE_ACCESS = "You need the Contributor role or higher on the lakehouse's workspace, or write access to the lakehouse."

_Answer = tuple[int, Mapping[str, str], bytes]  # status, headers with lower-case names, body
Send = Callable[[str, str, Mapping[str, str], "bytes | None"], _Answer]


def _send(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> _Answer:
    """Send one request. An HTTP error is an answer like any other."""
    request = urllib.request.Request(url, data=body, method=method, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, {name.lower(): value for name, value in response.headers.items()}, response.read()
    except urllib.error.HTTPError as error:
        with error:
            return error.code, {name.lower(): value for name, value in error.headers.items()}, error.read()


@dataclass(frozen=True)
class FabricConnection:
    """A connection as Fabric describes it. It holds no secrets."""

    id: str
    name: str
    type: str  # Fabric's own name, such as "SQL" or "AzurePostgreSQL"
    path: str  # such as "server;database"
    gateway: bool


class _Refused(ConnectionFailed):
    """An answer that isn't a success, with Fabric's error code."""

    def __init__(self, message: str, status: int, code: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


class Fabric:
    """Fabric's REST API and the default lakehouse's files, signed in as whoever runs the notebook."""

    workspace: str
    lakehouse: str | None
    lakehouse_workspace: str | None

    def __init__(
        self,
        send: Send = _send,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if detect().name != "fabric":
            raise ConfigError(
                "A fabric_connection only works in a Microsoft Fabric notebook. Give the server here instead."
            )
        import notebookutils

        context = notebookutils.runtime.context
        self.workspace = context.get("currentWorkspaceId") or ""
        self.lakehouse = context.get("defaultLakehouseId") or None
        self.lakehouse_workspace = context.get("defaultLakehouseWorkspaceId") or self.workspace
        self._send = send
        self._sleep = sleep
        self._clock = clock

    def connection(self, wanted: str) -> FabricConnection:
        """The connection with this ID or name."""
        if _GUID.fullmatch(wanted):
            what = f"read the connection {wanted}"
            return _connection(self._json("GET", f"{_API}connections/{wanted}", what, _CONNECTION_ACCESS))
        every = self._pages(f"{_API}connections", "list the connections", _CONNECTION_ACCESS)
        found = [item for item in every if item.get("displayName") == wanted]
        found = found or [item for item in every if str(item.get("displayName")).casefold() == wanted.casefold()]
        if not found:
            raise ConfigError(
                f"There is no Fabric connection named {wanted} that you can use. Check the name. {_CONNECTION_ACCESS}"
            )
        if len(found) > 1:
            raise ConfigError(
                f"{len(found)} Fabric connections are named {wanted}. Give the connection's ID instead of its name."
            )
        return _connection(found[0])

    def item(self, kind: str, name: str, workspace: str | None = None) -> str | None:
        """An item's ID by its type and name, or None when there is none."""
        found = self._find(kind, name, workspace)
        return None if found is None else str(found["id"])

    def pipeline(self, name: str, definition: Mapping[str, Any]) -> str:
        """Create the pipeline in the notebook's workspace, or bring it up to date, and give its ID."""
        written = json.dumps(definition, sort_keys=True)
        description = f"Made by dqparity. Definition {hashlib.sha256(written.encode()).hexdigest()[:16]}"
        parts = {
            "parts": [
                {
                    "path": "pipeline-content.json",
                    "payload": base64.b64encode(written.encode()).decode(),
                    "payloadType": "InlineBase64",
                }
            ]
        }
        found = self._find("DataPipeline", name) or self._create(name, description, parts)
        if found.get("description") != description:
            base = f"{_API}workspaces/{self.workspace}/items/{found['id']}"
            what = f"update the pipeline {name}"
            self._operation(f"{base}/updateDefinition", {"definition": parts}, what, _WRITE_ACCESS, safe=True)
            # Last, so that an update that failed is made again the next time.
            self._json("PATCH", base, what, _WRITE_ACCESS, {"description": description})
        return str(found["id"])

    def start(self, pipeline: str, parameters: Mapping[str, Any]) -> str:
        """Start a run and give its ID."""
        url = f"{_API}workspaces/{self.workspace}/items/{pipeline}/jobs/instances?jobType=Pipeline"
        body = {"executionData": {"parameters": dict(parameters)}}
        _, headers, _ = self._request("POST", url, "run a pipeline", _RUN_ACCESS, body)
        run = headers.get("location", "").rstrip("/").rsplit("/", 1)[-1]
        if not run:
            raise ConnectionFailed("Fabric started a pipeline run without saying which one. Run again.")
        return run

    def runs(self, pipeline: str, workspace: str | None = None) -> list[dict[str, Any]]:
        """The pipeline's latest runs, newest first."""
        url = f"{_API}workspaces/{workspace or self.workspace}/items/{pipeline}/jobs/instances"
        found = self._pages(url, "list the pipeline's runs", _VIEW_ACCESS)
        return sorted(found, key=lambda run: str(run.get("startTimeUtc") or ""), reverse=True)

    def run_state(self, pipeline: str, run: str) -> tuple[str, str | None]:
        """A run's status, and why it failed when Fabric says."""
        url = f"{_API}workspaces/{self.workspace}/items/{pipeline}/jobs/instances/{run}"
        body = self._json("GET", url, "read a pipeline run", _VIEW_ACCESS)
        reason = body.get("failureReason") or {}
        return str(body.get("status")), reason.get("message") or reason.get("errorCode")

    def activities(
        self, run: str, since: datetime, until: datetime | None = None, workspace: str | None = None
    ) -> list[dict[str, Any]]:
        """Every activity run of a pipeline run that changed in this time."""
        until = until or datetime.now(UTC) + timedelta(days=1)
        url = f"{_API}workspaces/{workspace or self.workspace}/datapipelines/pipelineruns/{run}/queryactivityruns"
        body: dict[str, Any] = {
            "filters": [],
            "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
            "lastUpdatedAfter": _utc(since),
            "lastUpdatedBefore": _utc(until),
        }
        found: list[dict[str, Any]] = []
        while True:
            # A POST that only reads, so it may be sent again.
            page = self._json("POST", url, "read a pipeline run's activities", _VIEW_ACCESS, body, safe=True)
            found += page.get("value") or []
            token = page.get("continuationToken")
            if not token:
                return found
            body = {**body, "continuationToken": token}

    def read_file(self, path: str) -> bytes:
        """A file of the default lakehouse, its path below Files/."""
        url = self._file_url(path)
        return self._request("GET", url, f"read Files/{path}", _FILE_ACCESS, audience="storage")[2]

    def delete(self, path: str) -> None:
        """Delete a file or folder of the default lakehouse. One that isn't there is fine."""
        url = f"{self._file_url(path)}?recursive=true"
        try:
            self._request("DELETE", url, f"delete Files/{path}", _FILE_ACCESS, audience="storage")
        except ConfigError as error:
            if not isinstance(error.__cause__, _Refused) or error.__cause__.status != 404:
                raise

    def _file_url(self, path: str) -> str:
        if not self.lakehouse:
            raise ConfigError("The notebook has no default lakehouse. Attach one and run again.")
        parts = path.strip("/").split("/")
        if any(part in ("", ".", "..") for part in parts):
            raise ValueError(f"not a path below Files/: {path!r}")
        return f"{_ONELAKE}/{self.lakehouse_workspace}/{self.lakehouse}/Files/{urllib.parse.quote('/'.join(parts))}"

    def _find(self, kind: str, name: str, workspace: str | None = None) -> dict[str, Any] | None:
        url = f"{_API}workspaces/{workspace or self.workspace}/items?type={urllib.parse.quote(kind)}"
        items = self._pages(url, f"look for the {kind} {name}", _VIEW_ACCESS)
        found = [item for item in items if item.get("displayName") == name]
        found = found or [item for item in items if str(item.get("displayName")).casefold() == name.casefold()]
        return found[0] if found else None

    def _create(self, name: str, description: str, definition: Mapping[str, Any]) -> dict[str, Any]:
        """Create the pipeline. When another notebook got there first, that one is used."""
        url = f"{_API}workspaces/{self.workspace}/items"
        body = {"displayName": name, "type": "DataPipeline", "description": description, "definition": definition}
        give_up = self._clock() + _OPERATION_LIMIT
        while True:
            try:
                self._operation(url, body, f"create the pipeline {name}", _WRITE_ACCESS)
            except ConnectionFailed as error:
                code = getattr(error, "code", "")
                if code == _NAME_NOT_FREE_YET and self._clock() < give_up:
                    self._sleep(10.0)  # Fabric refused it, so sending it again can't create two
                    continue
                # The name is taken, or the request may have worked although its answer was lost.
                found = self._find("DataPipeline", name)
                if found:
                    return found
                if code != _NAME_TAKEN or self._clock() >= give_up:
                    raise
                self._sleep(5.0)
                continue
            # A new item can take a moment to show up in the list.
            while True:
                found = self._find("DataPipeline", name)
                if found:
                    return found
                if self._clock() >= give_up:
                    raise ConnectionFailed(f"The pipeline {name} was created but isn't listed yet. Run again.")
                self._sleep(3.0)

    def _operation(self, url: str, body: Mapping[str, Any], what: str, need: str, *, safe: bool = False) -> None:
        """A POST that may finish later: wait until it has."""
        status, headers, _ = self._request("POST", url, what, need, body, safe=safe)
        if status != 202:
            return
        location = headers.get("location", "")
        wait = min(_seconds(headers.get("retry-after"), 2.0), 10.0)
        give_up = self._clock() + _OPERATION_LIMIT
        while location.startswith(_API) and self._clock() < give_up:
            self._sleep(wait)
            state = self._json("GET", location, what, need)
            if state.get("status") == "Succeeded":
                return
            if state.get("status") == "Failed":
                code = _code(state.get("error") or {})
                raise _Refused(f"Fabric couldn't {what} ({code}).", 200, code)
        raise ConnectionFailed(f"Fabric didn't finish when asked to {what}. Run again.")

    def _pages(self, url: str, what: str, need: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        next_url = url
        while True:
            page = self._json("GET", next_url, what, need)
            found += page.get("value") or []
            if page.get("continuationUri"):
                next_url = page["continuationUri"]
                if not next_url.startswith(_API):
                    raise ConnectionFailed(f"Fabric gave an unexpected address for the next page when asked to {what}.")
            elif page.get("continuationToken"):
                joint = "&" if "?" in url else "?"
                next_url = f"{url}{joint}continuationToken={urllib.parse.quote(page['continuationToken'], safe='')}"
            else:
                return found

    def _json(
        self,
        method: str,
        url: str,
        what: str,
        need: str,
        body: Mapping[str, Any] | None = None,
        *,
        safe: bool = False,
    ) -> dict[str, Any]:
        return _parsed(self._request(method, url, what, need, body, safe=safe)[2])

    def _request(
        self,
        method: str,
        url: str,
        what: str,
        need: str,
        body: Mapping[str, Any] | None = None,
        *,
        safe: bool = False,
        audience: str = "pbi",
    ) -> tuple[int, Mapping[str, str], bytes]:
        """One request, sent again after 429, 5xx and broken connections unless that could do something twice."""
        again = safe or method != "POST"
        data = None if body is None else json.dumps(body).encode()
        waits = iter(_BROKEN_WAITS if again else ())
        throttled = 0.0
        while True:
            headers = {"Authorization": f"Bearer {notebook_token(audience)}", "User-Agent": _AGENT}
            if audience == "storage":
                headers["x-ms-version"] = "2021-06-08"
            if data is not None:
                headers["Content-Type"] = "application/json"
            try:
                status, answer, raw = self._send(method, url, headers, data)
            except (OSError, http.client.HTTPException) as error:
                wait = next(waits, None)
                if wait is None:
                    raise ConnectionFailed(
                        f"The connection to Fabric broke when asked to {what}. Run again. ({type(error).__name__})"
                    ) from None
                self._sleep(wait)
                continue
            if status < 300:
                return status, answer, raw
            if status == 429 and throttled < _THROTTLE_LIMIT:
                wait = max(_seconds(answer.get("retry-after"), 10.0), 1.0)
                throttled += wait
                self._sleep(wait)
                continue
            if status >= 500:
                wait = next(waits, None)
                if wait is not None:
                    self._sleep(wait)
                    continue
            body_said = _parsed(raw)
            raise _error(status, _code(body_said), what, need, str(body_said.get("message")))


def _error(status: int, code: str, what: str, need: str, said: str) -> Exception:
    refused = _Refused(f"Fabric answered HTTP {status} ({code}) when asked to {what}. Run again.", status, code)
    error: Exception
    # Fabric checks this already when a pipeline is saved, and says it only in words.
    if "access to the connection" in said:
        error = ConfigError(f"Fabric didn't allow dqparity to {what}. {_CONNECTION_ACCESS} ({code})")
    elif status == 401:
        error = ConnectionFailed(
            f"Fabric didn't accept the notebook's sign-in when asked to {what}. "
            f"Run the notebook as a user with access. ({code})"
        )
    elif status == 403:
        error = ConfigError(f"Fabric didn't allow dqparity to {what}. {need} ({code})")
    elif status == 404:
        error = ConfigError(f"Fabric found nothing when asked to {what}. Check that it exists. {need} ({code})")
    else:
        return refused
    error.__cause__ = refused
    return error


def _code(body: Mapping[str, Any]) -> str:
    """The error code in an answer. Only the code is shown: the rest of an answer could quote what was sent."""
    nested = body.get("error")
    code = body.get("errorCode") or (nested.get("code") if isinstance(nested, Mapping) else None) or body.get("code")
    return re.sub(r"[^\w.-]", "", str(code))[:80] if code else "no error code"


def _parsed(raw: bytes) -> dict[str, Any]:
    try:
        body = json.loads(raw) if raw.strip() else {}
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _seconds(retry_after: str | None, otherwise: float) -> float:
    try:
        return float(retry_after) if retry_after else otherwise
    except ValueError:
        return otherwise


def _utc(moment: datetime) -> str:
    if moment.tzinfo:
        moment = moment.astimezone(UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _connection(item: Mapping[str, Any]) -> FabricConnection:
    details = item.get("connectionDetails") or {}
    return FabricConnection(
        id=str(item.get("id")),
        name=str(item.get("displayName") or item.get("id")),
        type=str(details.get("type") or ""),
        path=str(details.get("path") or ""),
        # Not by gatewayId: Fabric gives an ordinary cloud connection one too.
        gateway="Gateway" in str(item.get("connectivityType")),
    )
