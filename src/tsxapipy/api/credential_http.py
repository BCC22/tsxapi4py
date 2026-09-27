# tsxapipy/api/credential_http.py
"""Credential-bearing HTTP requests (MMF_SDK_CONFIG_EXPLICIT_1).

Every request whose body carries a credential (the login key, an application password) is built and sent only through
this module, and its response is decoded only here.

Disclosure rule: whatever fails, the text that leaves this module (log records and exception messages) is built only
from fixed strings, the action name chosen by the caller, the HTTP status code, the Python type name of an exception,
pydantic field locations (never input values) and the API's numeric ``errorCode``. It never contains exception text,
a response body, a request body, the API's ``errorMessage`` or any header.

Chaining rule: an ``AuthenticationError`` raised here is always raised outside any ``except`` block, so it has neither
``__cause__`` nor ``__context__``; the exception that triggered it (whose text may contain anything) is not reachable
from it or from a log record.

Token rule: a session token is accepted from a response only if it is a well-formed header value (1 to 8192 visible
ASCII characters, no whitespace or control characters), so a token can never make ``requests`` raise an exception
whose text repeats the Authorization header.

Disclosure guard (used by ``APIClient`` for server-controlled text on its request paths): ``secret_windows`` returns
every 4-character window of the given secrets; ``contains_secret`` reports whether a text shares any such window;
``exception_discloses`` applies the same test to every exception reachable through ``__cause__``, ``__context__``
(displayed or suppressed) and exception-group members, each by its own formatted form, str(), repr() and notes.
Text that shares a window is replaced by ``WITHHELD``.

Threat model: these rules bound what the SDK itself writes into log records and exception chains when the server or
the transport returns hostile content. They do not defend against code running in the same process (a transport or
hook that raises ``BaseException`` subclasses such as ``KeyboardInterrupt`` with arbitrary text, which propagate
unchanged by design, or a renderer that prints frame locals, which include the credential the request must carry).
"""
import logging
import re
import traceback
from typing import Any, Dict, FrozenSet, Optional, Tuple, Type, Union

import requests
from pydantic import BaseModel, ValidationError

from tsxapipy.api import schemas
from tsxapipy.api.exceptions import AuthenticationError

logger = logging.getLogger(__name__)

_JSON_HEADERS = {"Content-Type": "application/json", "Accept": "application/json"}
Timeout = Union[float, Tuple[float, float]]


WINDOW = 4
WITHHELD = "<withheld: text matched credential or token material>"
_HEADER_TOKEN = re.compile(r"[!-~]{1,8192}")


def token_is_well_formed(token: Any) -> bool:
    """True when ``token`` can be sent as a bearer header value without a header-validation exception."""
    return isinstance(token, str) and _HEADER_TOKEN.fullmatch(token) is not None


def secret_windows(*values: Any) -> FrozenSet[str]:
    """Every WINDOW-character substring of every str value (shorter values contribute nothing)."""
    out = set()
    for value in values:
        if isinstance(value, str) and len(value) >= WINDOW:
            out.update(value[i:i + WINDOW] for i in range(len(value) - WINDOW + 1))
    return frozenset(out)


_RENDER_BUDGET = 200000     # container nodes and leaves examined before the text is treated as disclosing (fail closed)


class _TooLarge(Exception):
    pass


def _renderings(obj: Any):
    """str() of ``obj`` and, for containers at any depth, of every key and leaf (str() of a container escapes its
    strings, so a secret containing a tab, a quote or a backslash would otherwise be missed). Iterative, no depth
    limit; more than _RENDER_BUDGET nodes raises _TooLarge."""
    first = obj if isinstance(obj, str) else str(obj)
    yield first
    yield repr(first)          # repr() re-escapes control characters: a covered output (repr of an exception) shows it
    todo, seen, n = [obj], set(), 0
    while todo:
        cur = todo.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        n += 1
        if n > _RENDER_BUDGET:
            raise _TooLarge()
        if isinstance(cur, dict):
            items = [x for kv in cur.items() for x in kv]
        elif isinstance(cur, (list, tuple, set, frozenset)):
            items = list(cur)
        else:
            continue
        n += len(items)
        if n > _RENDER_BUDGET:
            raise _TooLarge()
        for v in items:
            if isinstance(v, (dict, list, tuple, set, frozenset)):
                todo.append(v)
            else:
                leaf = v if isinstance(v, str) else str(v)
                yield leaf
                yield repr(leaf)


def contains_secret(text: Any, windows: FrozenSet[str]) -> bool:
    """True when ``text`` (its str(), and for containers every key and leaf at any depth) shares a window with
    ``windows``; anything that cannot be rendered, or is too large to examine, counts as True."""
    if not windows:
        return False
    try:
        for s in _renderings(text):
            if any(s[i:i + WINDOW] in windows for i in range(len(s) - WINDOW + 1)):
                return True
    except Exception:  # pylint: disable=broad-except
        return True
    return False


def exception_discloses(exc: Optional[BaseException], windows: FrozenSet[str]) -> bool:
    """True when anything a log record or a traceback could render for ``exc`` shares a window. Every exception
    reachable from ``exc`` -- through __cause__, __context__ (displayed or suppressed) and exception-group members, at
    any depth and width -- is checked by itself: its fully formatted form (which includes notes and SyntaxError text),
    str(), repr() and notes. Anything that cannot be rendered, or more than _RENDER_BUDGET exceptions, counts as True."""
    if exc is None:
        return False
    try:
        seen, todo = set(), [exc]
        while todo:
            e = todo.pop()
            if e is None or id(e) in seen:
                continue
            seen.add(id(e))
            if len(seen) > _RENDER_BUDGET:
                return True
            one = "".join(traceback.format_exception(type(e), e, None, chain=False))
            if contains_secret(one, windows) or contains_secret(str(e), windows) \
                    or contains_secret(repr(e), windows) or contains_secret(getattr(e, "__notes__", None) or [], windows):
                return True
            todo += [e.__cause__, e.__context__] + list(getattr(e, "exceptions", None) or [])
    except Exception:  # pylint: disable=broad-except
        return True
    return False


def withhold(text: Any, windows: FrozenSet[str]) -> str:
    """``text`` as str, or WITHHELD when it shares a window (or cannot be rendered)."""
    try:
        s = text if isinstance(text, str) else str(text)
    except Exception:  # pylint: disable=broad-except
        return WITHHELD
    return WITHHELD if contains_secret(text, windows) else s   # the object itself: containers are checked by leaf


def _fail(action: str, reason: str) -> AuthenticationError:
    message = "%s failed: %s" % (action, reason)
    logger.error(message)
    return AuthenticationError(message)


def field_locations(error: ValidationError) -> str:
    try:
        locs = sorted({".".join(str(p) for p in item.get("loc", ())) for item in error.errors(include_input=False)})
    except Exception:  # pylint: disable=broad-except
        return "unavailable"
    return ", ".join(locs) or "unavailable"


def numeric_code(value: Any) -> Optional[int]:
    """The API's errorCode, only when it is a small number (0-999): three digits cannot contain a 4-character window of
    any secret, so rendering it can never disclose one. Anything else is None (rendered as "unavailable")."""
    if isinstance(value, bool):
        return None
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 3:
        value = int(value)
    if isinstance(value, int) and 0 <= value <= 999:
        return value
    return None


def build_payload(action: str, model_cls: Type[BaseModel], **fields: Any) -> Dict[str, Any]:
    """Validate the request fields with ``model_cls`` and return the JSON payload (by alias)."""
    payload: Optional[Dict[str, Any]] = None
    reason: Optional[str] = None
    try:
        payload = model_cls(**fields).model_dump(by_alias=True)
    except ValidationError as error:
        reason = "invalid request parameters (fields: %s)" % field_locations(error)
    except Exception as error:  # pylint: disable=broad-except
        reason = "request could not be built (%s)" % type(error).__name__
    if reason is not None:
        raise _fail(action, reason)
    return payload


def post_credential_request(action: str, url: str, payload: Dict[str, Any], timeout: Timeout,
                            session: Optional[requests.Session] = None) -> Dict[str, Any]:
    """POST ``payload`` as JSON and return the decoded JSON object of a 2xx response."""
    data: Any = None
    reason: Optional[str] = None
    try:
        if session is not None:
            response = session.post(url, json=payload, timeout=timeout)
        else:
            response = requests.post(url, json=payload, headers=_JSON_HEADERS, timeout=timeout)
        status = response.status_code
        if not isinstance(status, int) or not 200 <= status < 300:
            reason = "HTTP status %s" % (status if isinstance(status, int) else "unavailable")
        else:
            try:
                data = response.json()
            except Exception as error:  # pylint: disable=broad-except
                reason = "response body is not JSON (%s)" % type(error).__name__
            else:
                if not isinstance(data, dict):
                    reason = "response body is not a JSON object"
    except Exception as error:  # pylint: disable=broad-except
        reason = "transport failure (%s)" % type(error).__name__
    if reason is not None:
        raise _fail(action, reason)
    return data


def parse_auth_response(action: str, data: Dict[str, Any]) -> schemas.AuthResponse:
    """Validate an authentication response; require success and a token."""
    model: Optional[schemas.AuthResponse] = None
    reason: Optional[str] = None
    try:
        model = schemas.AuthResponse.model_validate(data)
    except ValidationError as error:
        reason = "response did not match the expected schema (fields: %s)" % field_locations(error)
    except Exception as error:  # pylint: disable=broad-except
        reason = "response could not be validated (%s)" % type(error).__name__
    if reason is None and not (model.success and model.token):
        code = numeric_code(model.error_code)
        reason = "API reported failure (errorCode %s)" % (code if code is not None else "unavailable")
    if reason is None and not token_is_well_formed(model.token):
        reason = "response token is not a well-formed header value"
    if reason is not None:
        raise _fail(action, reason)
    return model
