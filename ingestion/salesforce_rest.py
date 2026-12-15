"""Phase 5 adapter: Salesforce REST (OAuth + SOQL snapshot queries).

Initial-load side of the real adapter (phase plan §5.2): scoped snapshot
queries with ``SystemModstamp >= initial_load_cutoff`` plus relationship
closure, producing the same canonical entity dicts the simulator seeds
(``object_name`` + snake_case fields + ``scope_reason``), so
``bootstrap.snapshot`` and everything downstream stay unchanged.

Credentials come from the environment only -- never Git, never defaults:

* Client credentials flow: ``SF_CLIENT_ID``, ``SF_CLIENT_SECRET``
  (requires a My Domain org and a run-as user on the Connected App).
* JWT bearer flow: ``SF_CLIENT_ID``, ``SF_USERNAME``,
  ``SF_JWT_PRIVATE_KEY`` (PEM) or ``SF_JWT_PRIVATE_KEY_PATH``. Signing
  needs RS256; the stdlib cannot sign, so a ``signer`` callable is
  injected by the caller (e.g. backed by ``cryptography`` in the
  deployment image). Without one, JWT auth fails loudly.
* ``SF_LOGIN_URL`` defaults to ``https://login.salesforce.com``
  (Developer Edition); sandbox orgs use ``https://test.salesforce.com``.
* ``SF_API_VERSION`` defaults to ``v60.0``.

HTTP goes through an injectable ``transport`` callable
``(method, url, headers, body_bytes) -> (status, json_dict)``; the
default uses stdlib ``urllib``. Tests inject a fake -- no real calls.
Bulk API 2.0 is the plan's preferred snapshot transport for volume
(§5.2.1); this REST query client covers Developer-Edition scale and
shares the SOQL builders either way.
"""

from __future__ import annotations

import json
import os
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ingestion.events import OBJECTS, parse_ts
from ingestion.salesforce_cdc import OBJECT_FIELDS, PARENTS

Transport = Callable[
    [str, str, dict[str, str], bytes | None], tuple[int, dict[str, Any]]]

DEFAULT_LOGIN_URL = "https://login.salesforce.com"
DEFAULT_API_VERSION = "v60.0"
_CLOSURE_ID_CHUNK = 200  # keep SOQL IN-lists bounded


class SalesforceRestError(RuntimeError):
    """Auth or query failure against the Salesforce REST API."""


@dataclass(frozen=True)
class SalesforceConfig:
    client_id: str
    client_secret: str | None = None
    username: str | None = None
    jwt_private_key: str | None = None
    login_url: str = DEFAULT_LOGIN_URL
    api_version: str = DEFAULT_API_VERSION

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> SalesforceConfig:
        env = os.environ if env is None else env
        client_id = env.get("SF_CLIENT_ID", "").strip()
        if not client_id:
            raise SalesforceRestError("SF_CLIENT_ID is not set")
        private_key = env.get("SF_JWT_PRIVATE_KEY") or None
        key_path = env.get("SF_JWT_PRIVATE_KEY_PATH")
        if not private_key and key_path:
            with open(key_path, encoding="utf-8") as handle:
                private_key = handle.read()
        config = cls(
            client_id=client_id,
            client_secret=env.get("SF_CLIENT_SECRET") or None,
            username=env.get("SF_USERNAME") or None,
            jwt_private_key=private_key,
            login_url=env.get("SF_LOGIN_URL", DEFAULT_LOGIN_URL).rstrip("/"),
            api_version=env.get("SF_API_VERSION", DEFAULT_API_VERSION),
        )
        if not config.client_secret and not (
                config.username and config.jwt_private_key):
            raise SalesforceRestError(
                "set SF_CLIENT_SECRET (client credentials) or "
                "SF_USERNAME + SF_JWT_PRIVATE_KEY[_PATH] (JWT bearer)")
        return config

    @property
    def auth_flow(self) -> str:
        return "client_credentials" if self.client_secret else "jwt_bearer"


def _urllib_transport(
    method: str, url: str, headers: dict[str, str], body: bytes | None,
) -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(url, data=body, headers=headers,
                                     method=method)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        payload = error.read()
        try:
            parsed = json.loads(payload or b"{}")
        except json.JSONDecodeError:
            parsed = {"error": payload.decode("utf-8", "replace")}
        if isinstance(parsed, list):  # REST errors arrive as a list
            parsed = {"errors": parsed}
        return error.code, parsed


# --------------------------------------------------------------------------
# SOQL builders (pure; unit-tested without HTTP)
# --------------------------------------------------------------------------
def select_fields(object_name: str) -> list[str]:
    if object_name not in OBJECTS:
        raise SalesforceRestError(f"unsupported object: {object_name!r}")
    return list(OBJECT_FIELDS[object_name])


def snapshot_soql(object_name: str, cutoff: str) -> str:
    """Scoped initial-load query: created OR modified since cutoff.

    ``SystemModstamp`` (not ``CreatedDate``) per ADR-010. Deleted rows
    are excluded by default SOQL; the snapshot is current state, and
    deletes after capture arrive as CDC tombstones.
    """
    parse_ts(cutoff)  # validates timezone-aware ISO before interpolation
    fields = ", ".join(select_fields(object_name))
    return (f"SELECT {fields} FROM {object_name} "
            f"WHERE SystemModstamp >= {cutoff} "
            f"ORDER BY SystemModstamp, Id")


def closure_soql(object_name: str, record_ids: list[str]) -> str:
    """Parent rows by Id, regardless of cutoff (relationship closure)."""
    if not record_ids:
        raise SalesforceRestError("closure query needs at least one Id")
    quoted = ", ".join(
        "'" + rid.replace("'", "\\'") + "'" for rid in record_ids)
    fields = ", ".join(select_fields(object_name))
    return f"SELECT {fields} FROM {object_name} WHERE Id IN ({quoted})"


def canonical_entity(object_name: str, record: dict[str, Any],
                     scope_reason: str) -> dict[str, Any]:
    """REST record -> canonical entity dict (simulator seed shape)."""
    entity: dict[str, Any] = {"object_name": object_name,
                              "scope_reason": scope_reason}
    for api_name, canonical in OBJECT_FIELDS[object_name].items():
        if api_name in record:
            entity[canonical] = record[api_name]
    return entity


# --------------------------------------------------------------------------
# Client
# --------------------------------------------------------------------------
class SalesforceRestClient:
    """OAuth + paginated SOQL query client (injectable transport)."""

    def __init__(
        self,
        config: SalesforceConfig,
        transport: Transport | None = None,
        signer: Callable[[bytes, str], bytes] | None = None,
    ):
        """``signer(signing_input, pem_private_key) -> signature bytes``
        is required only for the JWT bearer flow (RS256)."""
        self.config = config
        self.transport = transport or _urllib_transport
        self.signer = signer
        self._access_token: str | None = None
        self._instance_url: str | None = None

    # -- auth -------------------------------------------------------------
    def _jwt_assertion(self) -> str:
        if self.signer is None:
            raise SalesforceRestError(
                "JWT bearer flow needs an injected RS256 signer "
                "(stdlib cannot sign); use client credentials or pass "
                "signer=... backed by a crypto library")
        import base64

        def b64(raw: bytes) -> str:
            return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

        header = b64(json.dumps({"alg": "RS256"}).encode())
        claims = b64(json.dumps({
            "iss": self.config.client_id,
            "sub": self.config.username,
            "aud": self.config.login_url,
            "exp": int(time.time()) + 180,
        }).encode())
        signing_input = f"{header}.{claims}".encode()
        signature = self.signer(signing_input, self.config.jwt_private_key)
        return f"{header}.{claims}.{b64(signature)}"

    def authenticate(self) -> None:
        if self.config.auth_flow == "client_credentials":
            form = {
                "grant_type": "client_credentials",
                "client_id": self.config.client_id,
                "client_secret": self.config.client_secret,
            }
        else:
            form = {
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": self._jwt_assertion(),
            }
        status, payload = self.transport(
            "POST",
            f"{self.config.login_url}/services/oauth2/token",
            {"Content-Type": "application/x-www-form-urlencoded"},
            urllib.parse.urlencode(form).encode(),
        )
        if status != 200 or "access_token" not in payload:
            raise SalesforceRestError(
                f"OAuth {self.config.auth_flow} failed: HTTP {status} "
                f"{payload.get('error', payload)}")
        self._access_token = payload["access_token"]
        self._instance_url = payload["instance_url"].rstrip("/")

    def _get(self, path_or_url: str) -> dict[str, Any]:
        if self._access_token is None:
            self.authenticate()
        url = (path_or_url if path_or_url.startswith("http")
               else f"{self._instance_url}{path_or_url}")
        status, payload = self.transport(
            "GET", url,
            {"Authorization": f"Bearer {self._access_token}",
             "Accept": "application/json"},
            None,
        )
        if status != 200:
            raise SalesforceRestError(
                f"GET {url} failed: HTTP {status} {payload}")
        return payload

    # -- queries ------------------------------------------------------------
    def query_all(self, soql: str) -> list[dict[str, Any]]:
        """Run SOQL, following ``nextRecordsUrl`` pagination to the end."""
        quoted = urllib.parse.quote(soql)
        page = self._get(
            f"/services/data/{self.config.api_version}/query/?q={quoted}")
        records = list(page.get("records", []))
        while not page.get("done", True) and page.get("nextRecordsUrl"):
            page = self._get(page["nextRecordsUrl"])
            records.extend(page.get("records", []))
        # Strip REST bookkeeping; keep modelled fields only downstream.
        return [{k: v for k, v in r.items() if k != "attributes"}
                for r in records]

    def fetch_snapshot(self, cutoff: str) -> list[dict[str, Any]]:
        """Scoped snapshot for all four objects + relationship closure.

        Returns canonical entity dicts tagged ``CUTOFF`` /
        ``RELATIONSHIP_CLOSURE``, the exact input shape
        ``bootstrap.snapshot`` writes. Closure walks parents until
        stable (line item -> opportunity -> account).
        """
        selected: dict[tuple[str, str], dict[str, Any]] = {}
        for object_name in OBJECTS:
            for record in self.query_all(snapshot_soql(object_name, cutoff)):
                entity = canonical_entity(object_name, record, "CUTOFF")
                selected[(object_name, entity["id"])] = entity
        # Relationship closure: fetch referenced parents not yet selected.
        while True:
            wanted: dict[str, set[str]] = {}
            for (object_name, _), entity in selected.items():
                parent = PARENTS.get(object_name)
                if not parent:
                    continue
                parent_object, fk = parent
                parent_id = entity.get(fk)
                if parent_id and (parent_object, parent_id) not in selected:
                    wanted.setdefault(parent_object, set()).add(parent_id)
            if not wanted:
                break
            progressed = False
            for parent_object, ids in wanted.items():
                ordered = sorted(ids)
                for start in range(0, len(ordered), _CLOSURE_ID_CHUNK):
                    chunk = ordered[start:start + _CLOSURE_ID_CHUNK]
                    for record in self.query_all(
                            closure_soql(parent_object, chunk)):
                        entity = canonical_entity(
                            parent_object, record, "RELATIONSHIP_CLOSURE")
                        key = (parent_object, entity["id"])
                        if key not in selected:
                            selected[key] = entity
                            progressed = True
            if not progressed:  # parents deleted/invisible: stop, don't spin
                break
        return sorted(selected.values(),
                      key=lambda e: (e["object_name"], e["id"]))
