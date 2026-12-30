# services/request_servers/base.py
# CrossWatch - Shared contract and HTTP client for Radarr and Sonarr
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import codecs
import json as jsonlib
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

import requests

from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.value_coercion import coerce_bool

UA = http_user_agent("RequestServers", override_env="CW_REQUEST_SERVERS_UA")
READ_TIMEOUT = 15.0
WRITE_TIMEOUT = 60.0
LIBRARY_TIMEOUT = 120.0
CHUNK = 64 * 1024
MAX_ROW = 16 * 1024 * 1024
MAX_ID = 2 ** 63 - 1

ADDED = "added"
ALREADY_THERE = "already_there"
UPDATED = "updated"
FAILED = "failed"

NOT_REQUESTED = "not_requested"
REQUESTED = "requested"
DOWNLOADING = "downloading"
PARTLY_AVAILABLE = "partly_available"
AVAILABLE = "available"
NOT_MONITORED = "not_monitored"
MISSING = "missing"
WAITING = "waiting"

NOT_SEARCHED = "not_searched"
UNCERTAIN_CODES = frozenset({"timeout", "unreachable", "server_error", "bad_response"})


class RequestServerError(RuntimeError):
    def __init__(self, code: str, message: str = "", status: int = 0, details: list[str] | None = None) -> None:
        super().__init__(message or code)
        self.code = code
        self.message = message
        self.status = status
        self.details = details or []


@dataclass(frozen=True)
class Title:
    media_type: str
    title: str = ""
    year: int = 0
    tmdb: int = 0
    tvdb: int = 0
    imdb: str = ""
    anime: bool = False


@dataclass(frozen=True)
class Choices:
    seasons: tuple[int, ...] | None = None
    search: bool | None = None
    root_folder: str = ""
    quality_profile_id: int = 0
    tags: tuple[int, ...] | None = None


@dataclass(frozen=True)
class Search:
    commands: tuple[int, ...]
    items: tuple[int, ...]
    since: str
    whole: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {"commands": list(self.commands), "items": list(self.items), "since": self.since, **({"whole": True} if self.whole else {})}


Asked = tuple[Title, list[tuple[int, int]]]


@dataclass
class Result:
    outcome: str
    reason: str = ""
    message: str = ""
    item_id: int = 0
    seasons: list[int] = field(default_factory=list)
    missing_seasons: list[int] = field(default_factory=list)
    searching: bool = False
    asked: list[Asked] = field(default_factory=list)
    search: Search | None = None
    looked: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome,
            "reason": self.reason,
            "message": self.message,
            "item_id": self.item_id,
            "seasons": list(self.seasons),
            "missing_seasons": list(self.missing_seasons),
            "searching": self.searching,
        }


@dataclass(frozen=True)
class Wiped:
    files: int = 0
    size: int = 0
    episodes: tuple[int, ...] = ()
    error: Result | None = None


def as_int(value: Any) -> int:
    try:
        number = int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0
    return number if abs(number) <= MAX_ID else 0


def as_float(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0.0


def as_rows(value: Any) -> list[dict[str, Any]]:
    return [row for row in value if isinstance(row, dict)] if isinstance(value, list) else []


_GAP = re.compile(r"[\s,]*")


def json_rows(chunks: Iterable[bytes]) -> Iterator[dict[str, Any]]:
    decoder, text = jsonlib.JSONDecoder(), codecs.getincrementaldecoder("utf-8-sig")()
    buffer, started = "", False
    try:
        for chunk in chunks:
            buffer += text.decode(chunk)
            at = 0
            while True:
                gap = _GAP.match(buffer, at)
                at = gap.end() if gap else at
                if at >= len(buffer):
                    break
                if not started:
                    if buffer[at] != "[":
                        raise RequestServerError("bad_response")
                    started, at = True, at + 1
                    continue
                if buffer[at] == "]":
                    return
                try:
                    row, at = decoder.raw_decode(buffer, at)
                except ValueError:
                    break
                if isinstance(row, dict):
                    yield row
            buffer = buffer[at:]
            if len(buffer) > MAX_ROW:
                break
    except UnicodeDecodeError:
        pass
    raise RequestServerError("bad_response")


def normalize_server_url(value: Any) -> str:
    server = str(value or "").strip().rstrip("/")
    if server and not server.lower().startswith(("http://", "https://")):
        server = "http://" + server
    return server


def is_configured(block: Mapping[str, Any] | None) -> bool:
    data = block or {}
    return bool(normalize_server_url(data.get("server_url")) and str(data.get("api_key") or "").strip())


def failure(exc: RequestServerError) -> Result:
    return Result(FAILED, reason=exc.code, message=exc.message)


def unconfirmed(exc: RequestServerError, *, checked: bool) -> Result:
    unsure = exc.code == "timeout" or (not checked and exc.code != "server_error")
    return Result(FAILED, reason="unconfirmed" if unsure else exc.code, message=exc.message)


def _server_message(response: requests.Response) -> tuple[str, list[str]]:
    try:
        data = response.json()
    except ValueError:
        return "", []
    if isinstance(data, list):
        rows = as_rows(data)
        texts = [str(row.get("errorMessage") or "").strip() for row in rows]
        return " ".join(text for text in texts if text)[:400], [str(row.get("errorCode") or "") for row in rows] + [str(row.get("propertyName") or "") for row in rows]
    if isinstance(data, dict):
        text = str(data.get("message") or data.get("error") or "").strip()
        return text[:400], []
    return "", []


class Client:
    kind = ""
    features: tuple[str, ...] = ()

    def __init__(self, block: Mapping[str, Any]) -> None:
        self.block = dict(block or {})
        self.base = normalize_server_url(self.block.get("server_url"))
        self.key = str(self.block.get("api_key") or "").strip()
        self.verify = coerce_bool(self.block.get("verify_ssl", False), False)

    def send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
        timeout: float = 0,
        stream: bool = False,
    ) -> requests.Response:
        if not self.base:
            raise RequestServerError("server_url_required")
        if not self.key:
            raise RequestServerError("api_key_required")
        headers = {"Accept": "application/json", "User-Agent": UA, "X-Api-Key": self.key}
        limit = timeout or (READ_TIMEOUT if method == "GET" else WRITE_TIMEOUT)
        try:
            response = requests.request(
                method,
                self.base + path,
                params=dict(params) if params else None,
                json=json,
                headers=headers,
                timeout=(min(10.0, limit), limit),
                verify=self.verify,
                allow_redirects=False,
                stream=stream,
            )
        except requests.exceptions.SSLError:
            raise RequestServerError("invalid_ssl") from None
        except requests.Timeout:
            raise RequestServerError("timeout") from None
        except (requests.exceptions.InvalidURL, requests.exceptions.MissingSchema, requests.exceptions.InvalidSchema, UnicodeError):
            raise RequestServerError("invalid_url") from None
        except requests.RequestException:
            raise RequestServerError("unreachable") from None
        if 300 <= response.status_code < 400:
            raise RequestServerError("redirected", status=response.status_code)
        return response

    def rows(self, path: str, **kwargs: Any) -> Iterator[dict[str, Any]]:
        with self.send("GET", path, timeout=LIBRARY_TIMEOUT, stream=True, **kwargs) as response:
            try:
                self.check(response)
                yield from json_rows(response.iter_content(CHUNK))
            except requests.Timeout:
                raise RequestServerError("timeout") from None
            except requests.RequestException:
                raise RequestServerError("unreachable") from None

    def call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.send(method, path, **kwargs)
        self.check(response)
        return self.decode(response)

    def check(self, response: requests.Response) -> None:
        code = response.status_code
        if code < 400:
            return
        message, details = _server_message(response)
        if code in (401, 403):
            raise RequestServerError("invalid_api_key", status=code)
        if code == 404:
            raise RequestServerError("not_found", message, code)
        if code >= 500:
            raise RequestServerError("server_error", message, code)
        raise RequestServerError("rejected", message, code, details)

    @staticmethod
    def decode(response: requests.Response) -> Any:
        if not response.content:
            return None
        try:
            return response.json()
        except ValueError:
            raise RequestServerError("bad_response") from None
