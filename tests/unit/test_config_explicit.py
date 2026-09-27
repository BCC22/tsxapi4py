# tests/unit/test_config_explicit.py
"""MMF_SDK_CONFIG_EXPLICIT_1 — C-tests, refusals, static companions and T-NOLEAK.

In-session tests run under the one configuration installed by tests/conftest.py (DEMO row, api_url
https://unit.test, placeholder credentials "unit"/"unit"). Anything that needs a different configuration, or none,
runs in a cold child interpreter (``-I -B -X utf8``) with every TSXAPIPY_* variable removed from its environment and
with network and process creation refused by an audit hook. The DESIGN §2 import oracle is a separate harness and is
not part of this file.
"""
import ast
import dataclasses
import json
import math
import os
import random
import subprocess
import sys
import textwrap
import traceback
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
import requests
from requests.adapters import HTTPAdapter

import tsxapipy
from tsxapipy import config
from tsxapipy.api.client import APIClient
from tsxapipy.api.exceptions import ConfigurationError
from tsxapipy.auth import authenticate
from tsxapipy.config import Settings, URL_SETS, configure, get_settings, settings_for, settings_from_environ
from tsxapipy.pipeline.data_manager import DataManager
from tsxapipy.real_time import order_stream
from tsxapipy.real_time.base_stream import BaseStream
from tsxapipy.real_time.data_stream import DataStream
from tsxapipy.real_time.user_hub_stream import UserHubStream

SRC = Path(__file__).resolve().parents[2] / "src"
PKG = SRC / "tsxapipy"
UNIT_API = "https://unit.test"

EXPECTED_URL_SETS = {
    "LIVE": {
        "api": "https://api.topstepx.com",
        "market_hub": "https://rtc.topstepx.com/hubs/market",
        "user_hub": "https://rtc.topstepx.com/hubs/user",
    },
    "DEMO": {
        "api": "https://gateway-api-demo.s2f.projectx.com",
        "market_hub": "https://gateway-rtc-demo.s2f.projectx.com/hubs/market",
        "user_hub": "https://gateway-rtc-demo.s2f.projectx.com/hubs/user",
    },
}


def _now():
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------------------------------------------
# Stub transport shared by in-session and child tests. Every HTTP request made through requests ends at
# HTTPAdapter.send; the stub records it and answers from a plan, so nothing reaches a socket.
# ---------------------------------------------------------------------------------------------------------------

def _response(request, status, body):
    r = requests.Response()
    r.status_code = status
    r._content = (body if isinstance(body, str) else json.dumps(body)).encode("utf-8")  # pylint: disable=protected-access
    r.headers["Content-Type"] = "application/json"
    r.encoding = "utf-8"
    r.url = request.url
    r.request = request
    return r


class _Stub:
    def __init__(self, plan):
        self.plan = list(plan)
        self.calls = []

    def send(self, adapter, request, **kwargs):  # pylint: disable=unused-argument
        self.calls.append((request.method, request.url, request.body))
        if not self.plan:
            raise AssertionError("stub transport: unexpected request")
        return self.plan.pop(0)(request)


@pytest.fixture
def stub(monkeypatch):
    def install(*plan):
        s = _Stub(plan)
        monkeypatch.setattr(HTTPAdapter, "send", lambda self, request, **kw: s.send(self, request, **kw))
        return s
    return install


# ---------------------------------------------------------------------------------------------------------------
# Cold child interpreter
# ---------------------------------------------------------------------------------------------------------------

CHILD_PRELUDE = r'''
import sys, json
sys.path.insert(0, sys.argv[1])
_BLOCKED = []
def _mmf_guard(event, args):
    if event in ("socket.connect", "socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyname_ex",
                 "socket.gethostbyaddr", "socket.sendto", "socket.sendmsg", "subprocess.Popen", "os.system",
                 "os.exec", "os.spawn", "os.posix_spawn", "os.startfile", "os.fork"):
        _BLOCKED.append(event)
        raise RuntimeError("child guard: %s refused" % event)
sys.addaudithook(_mmf_guard)
def _mmf_result(obj):
    obj["_blocked"] = list(_BLOCKED)
    sys.stdout.write("\nMMF_RESULT " + json.dumps(obj, sort_keys=True) + "\n")
'''

CHILD_STUB = r'''
import json as _json
import requests as _requests
from requests.adapters import HTTPAdapter as _HTTPAdapter
STUB_CALLS = []
STUB_PLAN = []
def _resp(request, status, body):
    r = _requests.Response()
    r.status_code = status
    r._content = (body if isinstance(body, str) else _json.dumps(body)).encode("utf-8")
    r.headers["Content-Type"] = "application/json"
    r.encoding = "utf-8"
    r.url = request.url
    r.request = request
    return r
def _stub_send(self, request, **kw):
    STUB_CALLS.append((request.method, request.url, request.body))
    if not STUB_PLAN:
        raise AssertionError("stub transport: unexpected request")
    return STUB_PLAN.pop(0)(request)
_HTTPAdapter.send = _stub_send
'''


def _child_env(extra=None):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TSXAPIPY_")}
    env.update(extra or {})
    return env


def _run_child(code, cwd, extra_env=None, stdin_text=None, with_stub=False):
    source = CHILD_PRELUDE + (CHILD_STUB if with_stub else "") + textwrap.dedent(code)
    proc = subprocess.run(
        [sys.executable, "-I", "-B", "-X", "utf8", "-c", source, str(SRC)],
        cwd=str(cwd), env=_child_env(extra_env), input=stdin_text, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=180, check=False,
    )
    result = None
    for line in proc.stdout.splitlines():
        if line.startswith("MMF_RESULT "):
            result = json.loads(line[len("MMF_RESULT "):])
    assert proc.returncode == 0 and result is not None, (
        "child failed rc=%s\nstdout:\n%s\nstderr:\n%s" % (proc.returncode, proc.stdout[-4000:], proc.stderr[-4000:]))
    assert result["_blocked"] == [], result["_blocked"]
    return proc, result


# ===============================================================================================================
# C-1 · Settings
# ===============================================================================================================

def test_url_sets_are_the_bf50e5d_table_and_read_only():
    assert {k: dict(v) for k, v in URL_SETS.items()} == EXPECTED_URL_SETS
    with pytest.raises(TypeError):
        URL_SETS["PAPER"] = {}  # type: ignore[index]
    with pytest.raises(TypeError):
        URL_SETS["DEMO"]["api"] = "https://x.test"  # type: ignore[index]


@pytest.mark.parametrize("env", ["LIVE", "DEMO"])
def test_settings_for_fills_omitted_endpoints_from_the_row(env):
    s = settings_for(env)
    row = EXPECTED_URL_SETS[env]
    assert (s.environment, s.api_url, s.market_hub_url, s.user_hub_url) == (
        env, row["api"], row["market_hub"], row["user_hub"])
    assert s.username is None and s.api_key is None and not s.has_credentials
    assert s.contract_id is None and s.account_id is None
    assert s.token_expiry_safety_margin_minutes == 30 and s.default_token_lifetime_hours == 23.5


def test_settings_for_keeps_supplied_endpoints():
    s = settings_for("DEMO", api_url="https://a.test", market_hub_url="https://m.test/h", user_hub_url="https://u.test/h")
    assert (s.api_url, s.market_hub_url, s.user_hub_url) == ("https://a.test", "https://m.test/h", "https://u.test/h")


def test_settings_are_frozen():
    s = settings_for("DEMO")
    with pytest.raises(dataclasses.FrozenInstanceError):
        s.api_url = "https://x.test"  # type: ignore[misc]


def test_repr_and_str_hide_credentials():
    s = settings_for("DEMO", username="ZQXUSERZQX", api_key="ZQXKEYZQX")
    for text in (repr(s), str(s)):
        assert "ZQXUSERZQX" not in text and "ZQXKEYZQX" not in text
    assert s.has_credentials


def test_there_is_no_default_environment():
    with pytest.raises(TypeError):
        settings_for()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        Settings()  # type: ignore[call-arg]
    for bad in (None, "", "demo", "PAPER", "PRACTICE"):
        with pytest.raises(ConfigurationError):
            settings_for(bad)  # type: ignore[arg-type]


# ===============================================================================================================
# C-2 · the single validator
# ===============================================================================================================

INVALID = [
    ("empty api_url override", dict(api_url="")),
    ("http api_url", dict(api_url="http://x.test")),
    ("no host", dict(api_url="https://")),
    ("leading space", dict(api_url=" https://x.test")),
    ("inner space", dict(api_url="https://x .test")),
    ("userinfo", dict(api_url="https://u:p@x.test")),
    ("wss market hub", dict(market_hub_url="wss://x.test/h")),
    ("ftp user hub", dict(user_hub_url="ftp://x.test/h")),
    ("non-str url", dict(api_url=123)),
    ("username only", dict(username="u")),
    ("api_key only", dict(api_key="k")),
    ("empty username", dict(username="", api_key="k")),
    ("empty api_key", dict(username="u", api_key="")),
    ("padded username", dict(username=" u", api_key="k")),
    ("padded api_key", dict(username="u", api_key="k\n")),
    ("non-str api_key", dict(username="u", api_key=123)),
    ("empty contract_id", dict(contract_id="")),
    ("blank contract_id", dict(contract_id="   ")),
    ("bool account_id", dict(account_id=True)),
    ("str account_id", dict(account_id="123")),
    ("zero account_id", dict(account_id=0)),
    ("negative account_id", dict(account_id=-5)),
    ("float account_id", dict(account_id=1.5)),
    ("zero margin", dict(token_expiry_safety_margin_minutes=0)),
    ("bool margin", dict(token_expiry_safety_margin_minutes=True)),
    ("float margin", dict(token_expiry_safety_margin_minutes=1.5)),
    ("zero lifetime", dict(default_token_lifetime_hours=0)),
    ("negative lifetime", dict(default_token_lifetime_hours=-1.0)),
    ("nan lifetime", dict(default_token_lifetime_hours=math.nan)),
    ("inf lifetime", dict(default_token_lifetime_hours=math.inf)),
    ("str lifetime", dict(default_token_lifetime_hours="23.5")),
    ("bool lifetime", dict(default_token_lifetime_hours=True)),
    ("margin not shorter than lifetime", dict(token_expiry_safety_margin_minutes=60, default_token_lifetime_hours=1)),
]


@pytest.mark.parametrize("label,kwargs", INVALID, ids=[c[0] for c in INVALID])
def test_invalid_settings_are_refused_by_settings_for(label, kwargs):  # pylint: disable=unused-argument
    with pytest.raises(ConfigurationError):
        settings_for("DEMO", **kwargs)


@pytest.mark.parametrize("label,kwargs", INVALID, ids=[c[0] for c in INVALID])
def test_invalid_settings_are_refused_by_direct_construction(label, kwargs):  # pylint: disable=unused-argument
    row = EXPECTED_URL_SETS["DEMO"]
    base = dict(environment="DEMO", api_url=row["api"], market_hub_url=row["market_hub"], user_hub_url=row["user_hub"])
    base.update(kwargs)
    with pytest.raises(ConfigurationError):
        Settings(**base)


def test_direct_construction_refuses_unknown_environment():
    row = EXPECTED_URL_SETS["DEMO"]
    with pytest.raises(ConfigurationError):
        Settings(environment="PAPER", api_url=row["api"], market_hub_url=row["market_hub"],
                 user_hub_url=row["user_hub"])


def test_validator_messages_do_not_echo_values():
    probe = "QZXVALUEQZX"
    cases = [dict(username=" " + probe, api_key="k"), dict(username="u", api_key=probe + " "),
             dict(api_url=probe), dict(api_url="https://" + probe + "@x.test"), dict(contract_id=" ")]
    for kwargs in cases:
        with pytest.raises(ConfigurationError) as ei:
            settings_for("DEMO", **kwargs)
        assert probe not in str(ei.value)


def test_configure_requires_exact_settings_type():
    class SubSettings(Settings):
        pass
    row = EXPECTED_URL_SETS["DEMO"]
    fake = types.SimpleNamespace(environment="DEMO", api_url=row["api"], market_hub_url=row["market_hub"],
                                 user_hub_url=row["user_hub"])
    for bad in (None, {}, fake, SubSettings("DEMO", row["api"], row["market_hub"], row["user_hub"])):
        with pytest.raises(ConfigurationError):
            configure(bad)  # type: ignore[arg-type]
    assert get_settings().api_url == UNIT_API


def test_configure_revalidates_a_tampered_instance():
    s = settings_for("DEMO")
    object.__setattr__(s, "api_url", "http://tampered.test")
    with pytest.raises(ConfigurationError) as ei:
        configure(s)
    assert "api_url" in str(ei.value) and "already configured" not in str(ei.value)
    assert get_settings().api_url == UNIT_API


def test_configure_in_session_is_idempotent_for_equal_and_refuses_different():
    installed = get_settings()
    again = configure(settings_for("DEMO", api_url=UNIT_API, username="unit", api_key="unit"))
    assert again is installed
    with pytest.raises(ConfigurationError) as ei:
        configure(settings_for("DEMO"))
    assert "already configured" in str(ei.value)
    assert get_settings() is installed


def test_cold_configure_semantics(tmp_path):
    _, r = _run_child('''
        from tsxapipy.config import configure, get_settings, is_configured, settings_for
        from tsxapipy.api.exceptions import ConfigurationError
        out = {"before": is_configured()}
        a = settings_for("LIVE", username="u", api_key="k", account_id=7)
        out["first_is_a"] = configure(a) is a
        out["equal_copy_returns_a"] = configure(settings_for("LIVE", username="u", api_key="k", account_id=7)) is a
        try:
            configure(settings_for("DEMO", username="u", api_key="k", account_id=7))
            out["different"] = "accepted"
        except ConfigurationError as e:
            out["different"] = "refused" if "already configured" in str(e) else "other:" + str(e)
        out["still_a"] = get_settings() is a
        out["after"] = is_configured()
        _mmf_result(out)
    ''', tmp_path)
    assert r["before"] is False and r["after"] is True
    assert r["first_is_a"] and r["equal_copy_returns_a"] and r["still_a"]
    assert r["different"] == "refused"


# ===============================================================================================================
# settings_from_environ (pure function over the mapping it is given)
# ===============================================================================================================

def test_settings_from_environ_reads_only_tsxapipy_keys():
    s = settings_from_environ({
        "TSXAPIPY_ENVIRONMENT": "LIVE", "TSXAPIPY_USERNAME": "u", "TSXAPIPY_API_KEY": "k",
        "TSXAPIPY_ACCOUNT_ID": "42", "TSXAPIPY_CONTRACT_ID": "CON.F.US.X.Z25",
        "USERNAME": "ignored", "API_KEY": "ignored", "TRADING_ENVIRONMENT": "DEMO", "PATH": "/x",
    })
    assert (s.environment, s.api_url, s.username, s.api_key, s.account_id, s.contract_id) == (
        "LIVE", EXPECTED_URL_SETS["LIVE"]["api"], "u", "k", 42, "CON.F.US.X.Z25")


def test_settings_from_environ_endpoint_keys_and_refusals():
    s = settings_from_environ({"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_API_URL": "https://e.test"})
    assert s.api_url == "https://e.test" and not s.has_credentials
    refused = [
        {},
        {"USERNAME": "u", "API_KEY": "k"},
        {"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_API_URLX": "https://e.test"},
        {"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_ACCOUNT_ID": "abc"},
        {"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_ACCOUNT_ID": "0"},
        {"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_API_URL": ""},
        {"TSXAPIPY_ENVIRONMENT": "PAPER"},
        {"TSXAPIPY_ENVIRONMENT": "DEMO", "TSXAPIPY_USERNAME": "u"},
    ]
    for mapping in refused:
        with pytest.raises(ConfigurationError):
            settings_from_environ(mapping)


def test_cold_process_environment_is_never_read(tmp_path):
    """The child's real environment and a .env in its cwd carry TSXAPIPY_* values; nothing is picked up, nothing
    opens a .env, and the environment is not changed by importing every module."""
    (tmp_path / ".env").write_text(
        "TSXAPIPY_ENVIRONMENT=LIVE\nTSXAPIPY_USERNAME=dotenvuser\nTSXAPIPY_API_KEY=dotenvkey\n"
        "USERNAME=dotenvuser\nAPI_KEY=dotenvkey\nTRADING_ENVIRONMENT=LIVE\n", encoding="utf-8")
    _, r = _run_child('''
        import os, sys, importlib, pkgutil
        ENV_OPENS = []
        def _probe(event, args):
            if event == "open" and args and isinstance(args[0], (str, bytes, os.PathLike)):
                name = os.path.basename(os.fsdecode(args[0])).lower()
                if name == ".env" or name.startswith(".env."):
                    ENV_OPENS.append(event)
        sys.addaudithook(_probe)
        before = dict(os.environ)
        import tsxapipy
        mods = [m.name for m in pkgutil.walk_packages(tsxapipy.__path__, "tsxapipy.")]
        for m in mods:
            importlib.import_module(m)
        from tsxapipy.config import is_configured, settings_from_environ
        from tsxapipy.api.exceptions import ConfigurationError
        out = {"configured": is_configured(), "env_unchanged": dict(os.environ) == before,
               "env_opens": len(ENV_OPENS), "modules": len(mods)}
        try:
            settings_from_environ({})
            out["empty_mapping"] = "accepted"
        except ConfigurationError as e:
            out["empty_mapping"] = "refused" if "TSXAPIPY_ENVIRONMENT is required" in str(e) else "other"
        _mmf_result(out)
    ''', tmp_path, extra_env={"TSXAPIPY_ENVIRONMENT": "LIVE", "TSXAPIPY_USERNAME": "envuser",
                              "TSXAPIPY_API_KEY": "envkey", "USERNAME": "envuser", "API_KEY": "envkey"})
    assert r["configured"] is False and r["env_unchanged"] is True and r["env_opens"] == 0
    assert r["modules"] >= 28 and r["empty_mapping"] == "refused"


# ===============================================================================================================
# C-3 · single authority: unconfigured calls fail first, whatever else is supplied (cold child)
# ===============================================================================================================

def test_cold_every_consumer_raises_not_configured_first(tmp_path):
    _, r = _run_child('''
        from datetime import datetime, timezone
        from unittest.mock import Mock
        import tsxapipy
        from tsxapipy import config
        from tsxapipy.api.client import APIClient
        from tsxapipy.api.exceptions import ConfigurationError
        from tsxapipy.auth import authenticate
        from tsxapipy.pipeline.data_manager import DataManager
        from tsxapipy.real_time import order_stream
        from tsxapipy.real_time.base_stream import BaseStream
        from tsxapipy.real_time.data_stream import DataStream
        from tsxapipy.real_time.user_hub_stream import UserHubStream
        now = datetime.now(timezone.utc)
        cases = {
            "get_settings": lambda: config.get_settings(),
            "authenticate()": lambda: authenticate(),
            "authenticate(u,k)": lambda: authenticate("u", "k"),
            "APIClient(t,at)": lambda: APIClient("t", now),
            "APIClient(all overrides)": lambda: APIClient("t", now, "https://x.test", reauth_username="u",
                                                          reauth_api_key="k"),
            "initial_authenticate_app": lambda: APIClient.initial_authenticate_app("u", "p", "a", "v",
                                                                                   api_url="https://x.test"),
            "DataStream": lambda: DataStream(Mock(), "CON.F.US.X.Z25"),
            "UserHubStream": lambda: UserHubStream(Mock(), 1),
            "order_stream.UserHubStream": lambda: order_stream.UserHubStream("t", 1),
            "BaseStream(hub=market)": lambda: BaseStream(Mock(), hub="market"),
            "BaseStream(url)": lambda: BaseStream(Mock(), "https://x.test"),
            "DataManager()": lambda: DataManager(),
            "config.API_URL": lambda: config.API_URL,
            "config.USERNAME": lambda: config.USERNAME,
            "config.ACCOUNT_ID_TO_WATCH": lambda: config.ACCOUNT_ID_TO_WATCH,
            "tsxapipy.DEFAULT_CONFIG_CONTRACT_ID": lambda: tsxapipy.DEFAULT_CONFIG_CONTRACT_ID,
            "tsxapipy.TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES": lambda: tsxapipy.TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES,
        }
        out = {}
        for name, fn in cases.items():
            try:
                fn()
                out[name] = "NO_RAISE"
            except ConfigurationError as e:
                out[name] = "NOT_CONFIGURED" if "not configured" in str(e) else "OTHER_CONFIG:" + str(e)
            except Exception as e:  # pylint: disable=broad-except
                out[name] = "WRONG_TYPE:" + type(e).__name__
        try:
            exec("from tsxapipy.config import USER_HUB_URL", {})
            out["from-import legacy"] = "NO_RAISE"
        except ConfigurationError as e:
            out["from-import legacy"] = "NOT_CONFIGURED" if "not configured" in str(e) else "OTHER"
        ns = {}
        exec("from tsxapipy import *", ns)
        out["star_import_names"] = sorted(k for k in ns if not k.startswith("__"))
        out["http_calls"] = len(STUB_CALLS)
        _mmf_result(out)
    ''', tmp_path, with_stub=True)
    names = r.pop("star_import_names")
    assert r.pop("http_calls") == 0
    r.pop("_blocked")
    assert r and all(v == "NOT_CONFIGURED" for v in r.values()), r
    assert "configure" in names and "DEFAULT_CONFIG_CONTRACT_ID" not in names


# ===============================================================================================================
# C-3 · refusal of legacy per-call parameters, by position and by keyword (D-2 bound signatures)
# ===============================================================================================================

def _refused(call):
    with pytest.raises(ConfigurationError) as ei:
        call()
    assert "refused" in str(ei.value)
    return str(ei.value)


@pytest.mark.parametrize("args,kwargs", [
    (("u",), {}), ((None, "k"), {}), (("u", "k"), {}),
    ((), {"username": "u"}), ((), {"api_key": "k"}), ((), {"username": "u", "api_key": "k"}),
    (("",), {}), ((), {"api_key": ""}),
])
def test_authenticate_refuses_legacy_credentials(stub, args, kwargs):
    s = stub()
    _refused(lambda: authenticate(*args, **kwargs))
    assert s.calls == []


@pytest.mark.parametrize("args,kwargs", [
    ((None, "https://x.test"), {}),                                  # pos2 api_base_url
    ((None, ""), {}),                                                # empty string is still supplied
    ((None, None, 10.0, 30.0, "u"), {}),                             # pos5 reauth_username
    ((None, None, 10.0, 30.0, None, "k"), {}),                       # pos6 reauth_api_key
    ((None,), {"api_base_url": "https://x.test"}),
    ((None,), {"reauth_username": "u"}),
    ((None,), {"reauth_api_key": "k"}),
])
def test_apiclient_refuses_legacy_endpoint_and_credentials(args, kwargs):
    # args[0] is a placeholder for token_acquired_at, filled here so the parametrisation stays readable
    full = ("tok", _now()) + tuple(args[1:])
    _refused(lambda: APIClient(*full, **kwargs))


def test_apiclient_legitimate_positional_arguments_still_work():
    c = APIClient("tok", _now(), None, 5.0, 7.0, None, None, 10.0)
    assert (c.connect_timeout, c.read_timeout) == (5.0, 7.0)
    assert c._token_lifetime == timedelta(hours=10.0)  # pylint: disable=protected-access
    assert c.base_url == UNIT_API
    d = APIClient("tok", _now())
    assert d._token_lifetime == timedelta(hours=23.5)  # pylint: disable=protected-access
    with pytest.raises(ValueError):
        APIClient("tok", _now(), default_token_lifetime_hours=0)


def test_apiclient_holds_no_credential_copy():
    c = APIClient("tok", _now())
    assert not [k for k in vars(c) if "reauth" in k.lower() or "api_key" in k.lower() or "username" in k.lower()]
    assert "unit" not in [v for v in vars(c).values() if isinstance(v, str)]


def test_initial_authenticate_app_refuses_api_url(stub):
    s = stub()
    _refused(lambda: APIClient.initial_authenticate_app("u", "p", "a", "v", "https://x.test"))
    _refused(lambda: APIClient.initial_authenticate_app("u", "p", "a", "v", api_url="https://x.test"))
    assert s.calls == []


def test_base_stream_refuses_hub_url_and_resolves_hub_from_settings():
    m = Mock()
    _refused(lambda: BaseStream(m, "https://x.test"))
    _refused(lambda: BaseStream(m, hub_url="https://x.test"))
    for bad in (None, "", "MARKET", "order"):
        with pytest.raises(ConfigurationError):
            BaseStream(m, hub=bad)
    assert BaseStream(m, hub="market").hub_url == EXPECTED_URL_SETS["DEMO"]["market_hub"]
    assert BaseStream(m, None, None, hub="user").hub_url == EXPECTED_URL_SETS["DEMO"]["user_hub"]


def test_streams_take_hub_urls_from_settings():
    with patch.object(DataStream, "_refresh_auth_token_and_url"), patch.object(DataStream, "_build_connection"):
        ds = DataStream(Mock(), "CON.F.US.X.Z25")
    assert ds._wss_hub_url_no_token == "wss://gateway-rtc-demo.s2f.projectx.com/hubs/market"  # pylint: disable=protected-access
    with patch.object(UserHubStream, "_reinitialize_token_and_url"), patch.object(UserHubStream, "_build_connection"):
        us = UserHubStream(Mock(), 1)
    assert us._wss_hub_url_no_token == "wss://gateway-rtc-demo.s2f.projectx.com/hubs/user"  # pylint: disable=protected-access
    with patch.object(order_stream.UserHubStream, "_build_connection"):
        os_ = order_stream.UserHubStream("tok", 1)
    assert os_._hub_url_with_token == EXPECTED_URL_SETS["DEMO"]["user_hub"] + "?access_token=tok"  # pylint: disable=protected-access


def test_data_manager_default_account_comes_from_settings(tmp_path):
    assert DataManager().account_id_for_history is None
    assert DataManager(account_id_for_history=55).account_id_for_history == 55
    _, r = _run_child('''
        from tsxapipy.config import configure, settings_for
        configure(settings_for("DEMO", account_id=123))
        from tsxapipy.pipeline.data_manager import DataManager
        _mmf_result({"default": DataManager().account_id_for_history,
                     "explicit": DataManager(account_id_for_history=9).account_id_for_history})
    ''', tmp_path)
    assert r["default"] == 123 and r["explicit"] == 9


def test_authenticate_uses_configured_endpoint_and_credentials(stub):
    s = stub(lambda req: _response(req, 200, {"success": True, "errorCode": 0, "token": "T1"}))
    token, at = authenticate()
    assert token == "T1" and isinstance(at, datetime)
    method, url, body = s.calls[0]
    assert (method, url) == ("POST", UNIT_API + "/api/Auth/loginKey")
    assert json.loads(body) == {"userName": "unit", "apiKey": "unit"}


def test_reauthentication_reads_settings_at_call_time(stub):
    s = stub(
        lambda req: _response(req, 200, {"success": False, "errorCode": 1}),                    # /Auth/validate
        lambda req: _response(req, 200, {"success": True, "errorCode": 0, "token": "T2"}),      # /Auth/loginKey
        lambda req: _response(req, 200, {"success": True, "errorCode": 0, "accounts": []}),     # /Account/search
    )
    c = APIClient("old-token", _now() - timedelta(hours=30))
    assert c.get_accounts() == []
    urls = [u for _, u, _ in s.calls]
    assert urls == [UNIT_API + "/api/Auth/validate", UNIT_API + "/api/Auth/loginKey", UNIT_API + "/api/Account/search"]
    assert json.loads(s.calls[1][2]) == {"userName": "unit", "apiKey": "unit"}
    assert c.current_token == "T2"


# ===============================================================================================================
# C-4 · compatibility shim (PEP 562)
# ===============================================================================================================

def test_legacy_names_are_served_from_settings():
    row = EXPECTED_URL_SETS["DEMO"]
    assert config.API_URL == UNIT_API
    assert (config.MARKET_HUB_URL, config.USER_HUB_URL) == (row["market_hub"], row["user_hub"])
    assert (config.USERNAME, config.API_KEY) == ("unit", "unit")
    assert config.CONTRACT_ID is None and config.ACCOUNT_ID_TO_WATCH is None and config.ACCOUNT_ID_TO_WATCH_STR is None
    assert config.TRADING_ENV_SETTING == "DEMO"
    assert config.TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES == 30 and config.DEFAULT_TOKEN_LIFETIME_HOURS == 23.5
    assert tsxapipy.DEFAULT_CONFIG_CONTRACT_ID is None and tsxapipy.DEFAULT_CONFIG_ACCOUNT_ID_TO_WATCH is None
    assert tsxapipy.TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES == 30
    for mod in (config, tsxapipy):
        with pytest.raises(AttributeError):
            getattr(mod, "NO_SUCH_SETTING")


def test_legacy_account_str_is_derived(tmp_path):
    _, r = _run_child('''
        from tsxapipy import config
        import tsxapipy
        config.configure(config.settings_for("DEMO", account_id=77, contract_id="CON.F.US.X.Z25"))
        _mmf_result({"a": config.ACCOUNT_ID_TO_WATCH, "s": config.ACCOUNT_ID_TO_WATCH_STR,
                     "p": tsxapipy.DEFAULT_CONFIG_ACCOUNT_ID_TO_WATCH, "c": tsxapipy.DEFAULT_CONFIG_CONTRACT_ID})
    ''', tmp_path)
    assert (r["a"], r["s"], r["p"], r["c"]) == (77, "77", "77", "CON.F.US.X.Z25")


# ===============================================================================================================
# C-5 · import is side-effect free (unit-level companion; the DESIGN §2 oracle is the authority)
# ===============================================================================================================

def test_cold_import_emits_nothing_and_configures_nothing(tmp_path):
    proc, r = _run_child('''
        import logging, importlib, pkgutil, warnings
        records = []
        class _H(logging.Handler):
            def emit(self, record):
                records.append(record.name)
        root = logging.getLogger()
        h = _H(level=logging.NOTSET)
        root.addHandler(h)
        root.setLevel(logging.DEBUG)
        snapshot = (root.level, list(root.handlers), logging.root.manager.disable)
        # Attribute warnings by the frame that CALLS warnings.warn, not by the warning's reported filename: pydantic
        # reports its own deprecation warnings against tsxapipy/api/schemas.py via stacklevel, but the caller is
        # pydantic (a dependency observation, not an SDK emission).
        import os as _os
        sdk_root = _os.path.join(sys.argv[1], "tsxapipy")
        sdk_warnings = []
        _orig_warn, _orig_warn_explicit = warnings.warn, warnings.warn_explicit
        def _caller_is_sdk():
            f = sys._getframe(2)
            return _os.path.abspath(f.f_code.co_filename).startswith(sdk_root)
        def _warn(*a, **k):
            if _caller_is_sdk():
                sdk_warnings.append("warn")
            return _orig_warn(*a, **k)
        def _warn_explicit(*a, **k):
            if _caller_is_sdk():
                sdk_warnings.append("warn_explicit")
            return _orig_warn_explicit(*a, **k)
        warnings.warn, warnings.warn_explicit = _warn, _warn_explicit
        import tsxapipy
        for m in pkgutil.walk_packages(tsxapipy.__path__, "tsxapipy."):
            importlib.import_module(m.name)
        warnings.warn, warnings.warn_explicit = _orig_warn, _orig_warn_explicit
        sdk_loggers = {n: l for n, l in logging.root.manager.loggerDict.items()
                       if n.startswith("tsxapipy") and isinstance(l, logging.Logger)}
        bad = [n for n, l in sdk_loggers.items() if l.handlers or l.level != logging.NOTSET or not l.propagate
               or l.disabled or l.filters]
        _mmf_result({"sdk_records": [n for n in records if n.startswith("tsxapipy")],
                     "root_unchanged": snapshot == (root.level, list(root.handlers), logging.root.manager.disable),
                     "bad_loggers": bad, "sdk_warnings": sdk_warnings})
    ''', tmp_path)
    assert r["sdk_records"] == [] and r["bad_loggers"] == [] and r["sdk_warnings"] == []
    assert r["root_unchanged"] is True
    assert proc.stderr == ""
    assert [ln for ln in proc.stdout.splitlines() if ln.strip() and not ln.startswith("MMF_RESULT ")] == []


# ===============================================================================================================
# Static companions (AST scan of the SDK source; covers paths the dynamic oracle cannot observe)
# ===============================================================================================================

FORBIDDEN_MODULES = {"dotenv", "loguru", "structlog", "nt", "posix", "ctypes"}
FORBIDDEN_OS = {"environ", "environb", "getenv", "getenvb", "putenv", "unsetenv", "write"}
FORBIDDEN_SYS = {"stdout", "stderr", "__stdout__", "__stderr__"}
# string forms that would reach the same objects through getattr/importlib
FORBIDDEN_STRINGS = {"environ", "environb", "getenv", "getenvb", "putenv", "unsetenv",
                     "dotenv", "load_dotenv", "find_dotenv", "dotenv_values"}
CONFIG_API = {"Settings", "settings_for", "settings_from_environ", "configure", "get_settings", "is_configured",
              "URL_SETS", "refuse_overrides"}


def _sdk_sources():
    files = sorted(PKG.rglob("*.py"))
    assert len(files) >= 28
    return [(p, ast.parse(p.read_text(encoding="utf-8"), filename=str(p))) for p in files]


def test_static_no_forbidden_imports_or_references():
    findings = []
    for path, tree in _sdk_sources():
        rel = path.relative_to(SRC).as_posix()
        os_names, sys_names = {"os"}, {"sys"}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    top = a.name.split(".")[0]
                    if top in FORBIDDEN_MODULES:
                        findings.append((rel, node.lineno, "import " + a.name))
                    if a.name == "os":
                        os_names.add(a.asname or "os")
                    if a.name == "sys":
                        sys_names.add(a.asname or "sys")
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                if node.level == 0 and top in FORBIDDEN_MODULES:
                    findings.append((rel, node.lineno, "from " + node.module))
                if node.level == 0 and node.module in {"os", "os.path", "sys"}:
                    for a in node.names:
                        if a.name in FORBIDDEN_OS | FORBIDDEN_SYS | {"*"}:
                            findings.append((rel, node.lineno, "from %s import %s" % (node.module, a.name)))
            elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                if node.value.id in os_names and node.attr in FORBIDDEN_OS:
                    findings.append((rel, node.lineno, "os." + node.attr))
                if node.value.id in sys_names and node.attr in FORBIDDEN_SYS:
                    findings.append((rel, node.lineno, "sys." + node.attr))
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in (
                    "print", "__import__", "breakpoint"):
                findings.append((rel, node.lineno, node.func.id + "("))
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in FORBIDDEN_STRINGS:
                findings.append((rel, node.lineno, "string %r" % node.value))
    assert findings == []


def test_static_no_module_level_side_effects():
    findings = []
    for path, tree in _sdk_sources():
        rel = path.relative_to(SRC).as_posix()
        for node in tree.body:
            if isinstance(node, ast.Expr) and not isinstance(node.value, ast.Constant):
                findings.append((rel, node.lineno, ast.unparse(node)[:80]))
            elif isinstance(node, (ast.If, ast.For, ast.While, ast.With)):
                findings.append((rel, node.lineno, type(node).__name__))
    assert findings == []


def test_static_consumers_import_only_the_config_api():
    findings = []
    for path, tree in _sdk_sources():
        rel = path.relative_to(SRC).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                target = node.module or ""
                if (node.level == 0 and target == "tsxapipy.config") or (node.level > 0 and target == "config"):
                    extra = {a.name for a in node.names} - CONFIG_API
                    if extra:
                        findings.append((rel, node.lineno, sorted(extra)))
            elif isinstance(node, ast.Import):
                if any(a.name == "tsxapipy.config" for a in node.names):
                    findings.append((rel, node.lineno, "import tsxapipy.config"))
    assert findings == []


CONSUMERS = [
    ("tsxapipy/auth.py", None, "authenticate"),
    ("tsxapipy/api/client.py", "APIClient", "__init__"),
    ("tsxapipy/api/client.py", "APIClient", "initial_authenticate_app"),
    ("tsxapipy/real_time/data_stream.py", "DataStream", "__init__"),
    ("tsxapipy/real_time/user_hub_stream.py", "UserHubStream", "__init__"),
    ("tsxapipy/real_time/order_stream.py", "UserHubStream", "__init__"),
    ("tsxapipy/real_time/base_stream.py", "BaseStream", "__init__"),
    ("tsxapipy/pipeline/data_manager.py", "DataManager", "__init__"),
]


@pytest.mark.parametrize("rel,cls,func", CONSUMERS, ids=["%s:%s" % (c[0], c[2]) for c in CONSUMERS])
def test_static_consumers_read_settings_first(rel, cls, func):
    tree = ast.parse((SRC / rel).read_text(encoding="utf-8"))
    scope = tree.body
    if cls:
        scope = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == cls).body
    fn = next(n for n in scope if isinstance(n, ast.FunctionDef) and n.name == func)
    body = fn.body
    if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
        body = body[1:]
    first = body[0]
    calls = [n for n in ast.walk(first) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
             and n.func.id == "get_settings"]
    assert calls, "%s %s.%s: first statement is %s" % (rel, cls, func, ast.unparse(first)[:80])


NO_CHAINED_RAISE_FILES = ("tsxapipy/config.py", "tsxapipy/auth.py", "tsxapipy/api/credential_http.py")


@pytest.mark.parametrize("rel", NO_CHAINED_RAISE_FILES)
def test_static_no_raise_inside_except_in_credential_modules(rel):
    """An exception raised inside an except block keeps the handled exception as __context__ (even with
    'from None'), and that exception's text can carry a value. In these modules only a bare re-raise is allowed
    there."""
    tree = ast.parse((SRC / rel).read_text(encoding="utf-8"))
    findings = []
    for handler in (n for n in ast.walk(tree) if isinstance(n, ast.ExceptHandler)):
        for node in ast.walk(handler):
            if isinstance(node, ast.Raise) and node.exc is not None:
                findings.append(node.lineno)
    assert findings == [], "%s: raise with an exception inside an except block at lines %s" % (rel, findings)


CLIENT_TOKEN_PATHS = ("__init__", "_check_token_expiry", "_perform_re_authentication_internal",
                      "_validate_current_token_internal", "_post_request", "_post_request_for_outcome")


def test_static_no_raise_inside_except_in_client_token_paths():
    """The APIClient methods on the token cycle raise only outside except blocks (bare re-raise allowed)."""
    tree = ast.parse((SRC / "tsxapipy/api/client.py").read_text(encoding="utf-8"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "APIClient")
    funcs = {n.name: n for n in cls.body if isinstance(n, ast.FunctionDef)}
    findings = []
    for name in CLIENT_TOKEN_PATHS:
        for handler in (n for n in ast.walk(funcs[name]) if isinstance(n, ast.ExceptHandler)):
            findings += [(name, n.lineno) for n in ast.walk(handler) if isinstance(n, ast.Raise) and n.exc is not None]
    assert findings == []


HANDLER_BIND_ONLY_PATHS = CLIENT_TOKEN_PATHS + ("_interpret_post_failure", "_disclosure_windows")


def test_static_client_token_path_handlers_only_bind():
    """In the token-path methods an except handler only binds names (from names or constants), passes, or re-raises:
    no call, attribute access, subscript or formatting runs inside it, so nothing raised while interpreting a failure
    can carry the handled exception as __context__ (N2 SPEC_REVIEW_1-1)."""
    tree = ast.parse((SRC / "tsxapipy/api/client.py").read_text(encoding="utf-8"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "APIClient")
    funcs = {n.name: n for n in cls.body if isinstance(n, ast.FunctionDef)}
    def plain(node):          # a name or a constant: evaluating it runs no code
        return isinstance(node, (ast.Name, ast.Constant))

    def plain_target(node):
        return isinstance(node, ast.Name) or (isinstance(node, ast.Tuple) and all(isinstance(e, ast.Name)
                                                                                  for e in node.elts))

    def binds_only(stmt):
        if isinstance(stmt, ast.Pass) or (isinstance(stmt, ast.Raise) and stmt.exc is None):
            return True
        if isinstance(stmt, ast.Assign):
            value_ok = plain(stmt.value) or (isinstance(stmt.value, ast.Tuple) and all(plain(e) for e in stmt.value.elts))
            return value_ok and all(plain_target(t) for t in stmt.targets) and (
                not isinstance(stmt.value, ast.Tuple) or all(isinstance(t, ast.Tuple) and len(t.elts) == len(
                    stmt.value.elts) for t in stmt.targets))
        if isinstance(stmt, ast.AnnAssign):
            return isinstance(stmt.target, ast.Name) and stmt.value is not None and plain(stmt.value)
        return False
    def plain_type(node):     # the except clause's type expression is evaluated with the exception already caught
        return node is None or isinstance(node, (ast.Name, ast.Attribute)) and all(
            isinstance(n, (ast.Name, ast.Attribute, ast.Load)) for n in ast.walk(node)) or isinstance(node, ast.Tuple) \
            and all(plain_type(e) for e in node.elts)
    findings = []
    for name in HANDLER_BIND_ONLY_PATHS:
        for node in ast.walk(funcs[name]):
            if isinstance(node, getattr(ast, "TryStar", ())):
                findings.append((name, node.lineno, "except*"))
            if isinstance(node, ast.ExceptHandler):
                if not plain_type(node.type):
                    findings.append((name, node.lineno, "type"))
                findings += [(name, stmt.lineno) for stmt in node.body if not binds_only(stmt)]
    assert findings == []


def test_static_no_token_slices_in_log_calls():
    """No logging call in the SDK renders a subscript (slice) of anything named like a token (O-1)."""
    findings = []
    for path, tree in _sdk_sources():
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in (
                    "debug", "info", "warning", "error", "critical", "exception", "log"):
                for sub in (n for a in list(node.args) + [k.value for k in node.keywords] for n in ast.walk(a)
                            if isinstance(n, ast.Subscript)):
                    target = ast.unparse(sub.value).lower()
                    if "token" in target:
                        findings.append((path.relative_to(SRC).as_posix(), node.lineno))
    assert findings == []


def test_token_format_and_disclosure_guard():
    from tsxapipy.api import credential_http as ch  # pylint: disable=import-outside-toplevel
    for good in ("a", "eyJhbGciOi.J9-_~+/=", "!" * 8192):
        assert ch.token_is_well_formed(good)
    for bad in (None, "", "tok en", "tok\r\n", "tok\n", "tok\x00", "tök", "t" * 8193, b"tok", 7):
        assert not ch.token_is_well_formed(bad)
    w = ch.secret_windows("QZXSECRETQZX", None, "ab")
    assert "QZXS" in w and len(w) == 9
    assert ch.withhold("fine text", w) == "fine text"
    assert ch.withhold("x ECRE y", w) == ch.WITHHELD                  # one shared window is enough
    assert ch.withhold({"k": "RETQ"}, w) == ch.WITHHELD                # non-str rendered first
    assert ch.withhold("anything", frozenset()) == "anything"

    class Bad:
        def __str__(self):
            raise RuntimeError("no")
    assert ch.withhold(Bad(), w) == ch.WITHHELD                       # unrenderable counts as disclosing
    inner = ValueError("carries SECRET")
    outer = RuntimeError("clean")
    outer.__context__ = inner
    assert ch.exception_discloses(outer, w) and not ch.exception_discloses(RuntimeError("clean"), w)
    noted = RuntimeError("clean")
    noted.add_note("note QZXS")
    assert ch.exception_discloses(noted, w)                           # notes are rendered by tracebacks
    member = ValueError("inner")
    member.__cause__ = ValueError("cause RETQ")
    assert ch.exception_discloses(ExceptionGroup("grp", [member]), w)  # group members and their chains
    syn = SyntaxError("bad")
    syn.text = "ECRE"
    assert ch.exception_discloses(syn, w)                             # SyntaxError source text
    wt = ch.secret_windows("QZX\tSECRET\tQZX")
    assert ch.withhold({"m": "x QZX\tSEC y"}, wt) == ch.WITHHELD         # str(dict) escapes the tab; leaves do not
    deep = "x QZX\tSEC y"
    for _ in range(40):
        deep = {"k": [deep]}
    assert ch.withhold(deep, wt) == ch.WITHHELD                        # no depth limit on leaves
    big = list(range(ch._RENDER_BUDGET + 10))  # pylint: disable=protected-access
    assert ch.withhold([big], wt) == ch.WITHHELD                       # too large to examine: fail closed
    assert ch.numeric_code(7) == 7 and ch.numeric_code("12") == 12 and ch.numeric_code(999) == 999
    for code in (1000, 7390418265, "2026", "20260926", -1, True, "٣", 3.0, None):
        assert ch.numeric_code(code) is None                            # 4+ digits could hold a secret window
    esc = "\\tG\\nH\\tJ\\nK\\tM\\nN"                                   # a secret made of literal backslash escapes
    assert ch.withhold("echo \tG\nH\tJ\nK\tM\nN", ch.secret_windows(esc)) == ch.WITHHELD   # its repr() re-escapes
    ctx = ConnectionError("clean")
    ctx.__context__ = syn
    ctx.__suppress_context__ = True
    assert ch.exception_discloses(ctx, w)                              # a suppressed context is still checked


def test_parse_auth_response_refuses_malformed_token():
    from tsxapipy.api.credential_http import parse_auth_response  # pylint: disable=import-outside-toplevel
    from tsxapipy.api.exceptions import AuthenticationError  # pylint: disable=import-outside-toplevel
    for tok in ("QZXTOK\r\nX: 1", "QZX TOK", "QZXTOK\n"):
        with pytest.raises(AuthenticationError) as ei:
            parse_auth_response("Unit action", {"success": True, "errorCode": 0, "token": tok})
        assert "QZX" not in str(ei.value) and ei.value.__context__ is None
    assert parse_auth_response("Unit action", {"success": True, "errorCode": 0, "token": "QZXTOK"}).token == "QZXTOK"


def test_static_credential_requests_built_only_in_credential_http():
    """AuthLoginKeyRequest / AuthLoginAppRequest are instantiated only by credential_http.build_payload."""
    findings = []
    for path, tree in _sdk_sources():
        rel = path.relative_to(SRC).as_posix()
        if rel == "tsxapipy/api/credential_http.py":
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                f = node.func
                name = f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", None)
                if name in ("AuthLoginKeyRequest", "AuthLoginAppRequest"):
                    findings.append((rel, node.lineno, name))
    assert findings == []


def test_credential_request_models_hide_secrets_in_repr():
    from tsxapipy.api import schemas  # pylint: disable=import-outside-toplevel
    k = schemas.AuthLoginKeyRequest(userName="u", apiKey="QZXKEYQZX")
    a = schemas.AuthLoginAppRequest(userName="u", password="QZXPWDQZX", appId="a", verifyKey="QZXVFYQZX")
    r = schemas.AuthResponse(success=True, token="QZXTOKQZX")
    v = schemas.AuthValidateResponse(success=True, newToken="QZXTOKQZX")
    text = repr(k) + str(k) + repr(a) + str(a) + repr(r) + str(r) + repr(v) + str(v)
    for secret in ("QZXKEYQZX", "QZXPWDQZX", "QZXVFYQZX", "QZXTOKQZX"):
        assert secret not in text


def test_numeric_error_code_never_renders_secret_digits(stub):
    """A success:false body whose errorCode is a digit run of the bearer token: the text is withheld and the code is
    not rendered either (N2 SPEC_REVIEW_1-1, round 4)."""
    from tsxapipy.api.client import APIClient  # pylint: disable=import-outside-toplevel
    from tsxapipy.api.credential_http import WITHHELD  # pylint: disable=import-outside-toplevel
    from tsxapipy.api.exceptions import APIError  # pylint: disable=import-outside-toplevel
    token = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjE3NTgwMDAwMDB9.GHJK7390418265MNPQ"
    for code in (7390418265, "739041826", 739):
        stub(lambda req, code=code: _response(req, 200, {"success": False, "errorCode": code}))
        with pytest.raises(APIError) as ei:
            APIClient(token, _now()).get_accounts()
        text = str(ei.value) + repr(ei.value) + "".join(traceback.format_exception(ei.value))
        assert WITHHELD in str(ei.value) or code == 739
        assert "7390" not in text and "3904" not in text and "9041" not in text


@pytest.mark.parametrize("kind", ["transport", "unexpected", "http400", "http500", "api_failure", "bad_shape",
                                  "not_json", "json_list"])
def test_credential_http_failures_carry_no_request_content(stub, kind):
    from tsxapipy.api.credential_http import parse_auth_response, post_credential_request  # pylint: disable=import-outside-toplevel
    from tsxapipy.api.exceptions import AuthenticationError  # pylint: disable=import-outside-toplevel
    secret = "QZXSECRETQZX"

    def body(req):
        return req.body.decode() if isinstance(req.body, bytes) else str(req.body)

    def raiser(exc):
        def f(req):
            raise exc(body(req))
        return f
    plans = {
        "transport": raiser(requests.exceptions.ConnectionError),
        "unexpected": raiser(RuntimeError),
        "http400": lambda req: _response(req, 400, {"errors": {"apiKey": [body(req)]}}),
        "http500": lambda req: _response(req, 500, body(req)),
        "api_failure": lambda req: _response(req, 200, {"success": False, "errorCode": "7", "errorMessage": body(req)}),
        "bad_shape": lambda req: _response(req, 200, {"success": body(req)}),
        "not_json": lambda req: _response(req, 200, "<" + body(req)),
        "json_list": lambda req: _response(req, 200, [body(req)]),
    }
    stub(plans[kind])
    with pytest.raises(AuthenticationError) as ei:
        data = post_credential_request("Unit action", UNIT_API + "/x", {"apiKey": secret}, timeout=1)
        parse_auth_response("Unit action", data)
    e = ei.value
    assert secret not in str(e) and secret not in repr(e)
    assert e.__cause__ is None and e.__context__ is None


def test_static_dependency_metadata_unchanged():
    try:
        import tomllib  # pylint: disable=import-outside-toplevel
    except ImportError:  # Python < 3.11
        pytest.skip("tomllib unavailable")
    data = tomllib.loads((SRC.parent / "pyproject.toml").read_text(encoding="utf-8"))
    assert data["build-system"] == {"requires": ["setuptools>=61.0", "wheel"],
                                    "build-backend": "setuptools.build_meta"}
    assert data["project"]["version"] == "0.4.0" and tsxapipy.__version__ == "0.4.0"
    assert data["project"]["requires-python"] == ">=3.8"
    assert data["project"]["dependencies"] == [
        "requests>=2.25.0,<3.0.0", "python-dotenv>=0.19.0,<1.1.0", "pandas>=1.3.0,<2.3.0",
        "pyarrow>=7.0.0,<17.0.0", "pytz>=2021.1", "signalrcore>=0.9.0,<1.0.0"]


# ===============================================================================================================
# T-NOLEAK (DESIGN §2.5): synthetic sentinel credentials must not appear in any captured text
# ===============================================================================================================

ALPHABET = "GHJKMNPQRSTVWXYZ"


def _windows_of(s):
    return {s[i:i + 4] for i in range(len(s) - 3)}


def _sentinels():
    """-> (key, user, decoys). decoys[:17] are true decoys; decoys[17:] are three further secrets (password, initial
    token, issued token) used by T-NOLEAK. No true decoy shares a 4-character window with any secret, so a real or
    planted secret window can never register as a decoy hit."""
    rng = random.Random(0x4D4D46)  # fixed seed: the run is reproducible

    def gen():
        while True:
            k = "".join(rng.choice(ALPHABET) for _ in range(40))
            if "HTTP" not in k and "TTPS" not in k:
                return k
    secrets_ = []
    while len(secrets_) < 5:
        k = gen()
        if k not in secrets_:
            secrets_.append(k)
    taken = set().union(*(_windows_of(s) for s in secrets_))
    decoys = []
    while len(decoys) < 17:
        d = gen()
        if d not in decoys and not taken & _windows_of(d):
            decoys.append(d)
    return secrets_[0], secrets_[1], decoys + secrets_[2:]


def _windows(s):
    return {s[i:i + 4] for i in range(len(s) - 3)}


def _hits(corpus, secret):
    return sum(1 for w in _windows(secret) if w in corpus)


TNOLEAK_CHILD = r'''
import http.client, io, logging, sys, traceback
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
import requests
spec = json.loads(sys.stdin.read())
KEY, USER, PASSWORD, TOK1, TOK2, CORPUS = (spec["key"], spec["user"], spec["password"], spec["tok1"], spec["tok2"],
                                            spec["corpus"])
texts = []


def chain_texts(exc):
    # every exception reachable through __cause__ or __context__, whether or not display is suppressed
    seen, out, todo = set(), [], [exc]
    while todo:
        e = todo.pop()
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        out += [str(e), repr(e), "".join(traceback.format_exception(type(e), e, e.__traceback__)),
                "".join(traceback.format_exception(type(e), e, None, chain=False))]
        todo += [e.__cause__, e.__context__] + list(getattr(e, "exceptions", None) or [])
    return out, len(seen)


chain_lengths = {}
chain_types = {}
auth_links = {}


def chain_shape(exc):
    # breadth-first exception types; and how many AuthenticationError nodes carry a __cause__ or __context__
    seen, order, todo, links = set(), [], [exc], 0
    while todo:
        e = todo.pop(0)
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        order.append(type(e).__name__)
        if type(e).__name__ == "AuthenticationError" and (e.__cause__ is not None or e.__context__ is not None):
            links += 1
        todo += [e.__cause__, e.__context__]
    return order, links


class _Cap(logging.Handler):
    def emit(self, record):
        texts.append(record.getMessage())
        if record.exc_info and record.exc_info[1] is not None:
            texts.extend(chain_texts(record.exc_info[1])[0])
        if record.stack_info:
            texts.append(record.stack_info)
root = logging.getLogger()
root.addHandler(_Cap(level=logging.NOTSET))
root.setLevel(logging.DEBUG)
for n in ("urllib3", "requests", "tsxapipy"):
    logging.getLogger(n).setLevel(logging.DEBUG)
http.client.HTTPConnection.debuglevel = 5   # no effect with the stub transport; kept so any real use would show
logging.captureWarnings(True)

from tsxapipy.config import Settings, configure, settings_for, settings_from_environ
from tsxapipy.api.client import APIClient
from tsxapipy.auth import authenticate
from tsxapipy.real_time.base_stream import BaseStream

outcomes = {}
def drive(name, fn):
    try:
        fn()
        outcomes[name] = "ok"
    except BaseException as e:  # pylint: disable=broad-except
        outcomes[name] = type(e).__name__
        more, n = chain_texts(e)
        texts.extend(more)
        chain_lengths[name] = n
        chain_types[name], auth_links[name] = chain_shape(e)

ok = lambda body: (lambda req: _resp(req, 200, body))
def boom(exc):
    def f(req):
        raise exc
    return f
def boom_with(make):
    def f(req):
        raise make(req)
    return f

def body_of(req):
    b = req.body
    return b.decode("utf-8", "replace") if isinstance(b, bytes) else str(b)

# Hostile responses: each one puts the full request body (which carries the credential) into the text a careless
# SDK would log or raise.
ECHO = {
    "transport_echo": lambda req: (_ for _ in ()).throw(requests.exceptions.ConnectionError("reset after " + body_of(req))),
    "unexpected_echo": lambda req: (_ for _ in ()).throw(RuntimeError("internal: " + body_of(req))),
    "http400_echo": lambda req: _resp(req, 400, {"title": "One or more validation errors occurred.",
                                                "errors": {"apiKey": ["bad value " + body_of(req)]}}),
    "http500_echo": lambda req: _resp(req, 500, "server error for " + body_of(req)),
    "api_failure_echo": lambda req: _resp(req, 200, {"success": False, "errorCode": "7",
                                                     "errorMessage": "rejected " + body_of(req)}),
    "bad_shape_echo": lambda req: _resp(req, 200, {"success": "x" + body_of(req), "token": TOK2}),
    "not_json_echo": lambda req: _resp(req, 200, "<html>" + body_of(req) + "</html>"),
    "json_list_echo": lambda req: _resp(req, 200, [body_of(req)]),
}

settings = settings_for("DEMO", api_url="https://noleak.test", username=USER, api_key=KEY)
texts += [repr(settings), str(settings)]
configure(settings)

# invalid Settings construction
drive("invalid:padded_key", lambda: settings_for("DEMO", username=USER, api_key=KEY + " "))
drive("invalid:key_missing", lambda: settings_for("DEMO", username=USER))
drive("invalid:url_is_key", lambda: settings_for("DEMO", username=USER, api_key=KEY, api_url=KEY))
drive("invalid:userinfo", lambda: settings_for("DEMO", username=USER, api_key=KEY,
                                              api_url="https://" + USER + ":" + KEY + "@h.test"))
drive("invalid:environment", lambda: Settings(KEY, "https://a.test", "https://m.test", "https://u.test"))
drive("invalid:environ_account", lambda: settings_from_environ({"TSXAPIPY_ENVIRONMENT": "DEMO",
      "TSXAPIPY_USERNAME": USER, "TSXAPIPY_API_KEY": KEY, "TSXAPIPY_ACCOUNT_ID": KEY}))
drive("invalid:reconfigure", lambda: configure(settings_for("DEMO", username=USER + "G", api_key=KEY + "G")))

# refused per-call overrides
drive("refused:authenticate", lambda: authenticate(username=USER, api_key=KEY))
drive("refused:authenticate_pos", lambda: authenticate(USER, KEY))
drive("refused:apiclient_reauth", lambda: APIClient(TOK1, datetime.now(timezone.utc),
                                                    reauth_username=USER, reauth_api_key=KEY))
drive("refused:apiclient_url", lambda: APIClient(TOK1, datetime.now(timezone.utc), KEY))
drive("refused:basestream", lambda: BaseStream(Mock(), KEY))

# authenticate() through the stub transport
STUB_PLAN[:] = [ok({"success": True, "errorCode": 0, "token": TOK2})]
drive("auth:success", authenticate)
STUB_PLAN[:] = [ok({"success": False, "errorCode": 3, "errorMessage": "Invalid credentials", "token": None})]
drive("auth:api_failure", authenticate)
STUB_PLAN[:] = [lambda req: _resp(req, 401, "unauthorized")]
drive("auth:http_401", authenticate)
STUB_PLAN[:] = [boom(requests.exceptions.ConnectionError("stub connection reset"))]
drive("auth:transport_raises", authenticate)
STUB_PLAN[:] = [boom(RuntimeError("stub internal failure"))]
drive("auth:unexpected_raises", authenticate)
STUB_PLAN[:] = [ok({"unexpected": "shape", "success": "maybe"})]
drive("auth:bad_response_shape", authenticate)
for kind, fn in ECHO.items():
    STUB_PLAN[:] = [fn]
    drive("auth:" + kind, authenticate)

# APIClient construction and the re-authentication paths
old = datetime.now(timezone.utc) - timedelta(hours=30)
def client_call(plan, acquired):
    def run():
        STUB_PLAN[:] = plan
        c = APIClient(TOK1, acquired)
        texts.append(repr(c))
        c.get_accounts()
    return run
drive("reauth:success", client_call([ok({"success": False, "errorCode": 1}),
                                     ok({"success": True, "errorCode": 0, "token": TOK2}),
                                     ok({"success": True, "errorCode": 0, "accounts": []})], old))
drive("reauth:transport_raises", client_call([ok({"success": False, "errorCode": 1}),
                                              boom(requests.exceptions.ConnectionError("stub reset"))], old))
drive("reauth:api_failure", client_call([ok({"success": False, "errorCode": 1}),
                                         ok({"success": False, "errorCode": 3, "errorMessage": "bad key"})], old))
drive("reauth:after_401", client_call([lambda req: _resp(req, 401, "expired"),
                                       ok({"success": True, "errorCode": 0, "token": TOK2}),
                                       ok({"success": True, "errorCode": 0, "accounts": []})],
                                      datetime.now(timezone.utc)))
for kind, fn in ECHO.items():
    drive("reauth:" + kind, client_call([ok({"success": False, "errorCode": 1}), fn], old))

# session tokens on the re-authentication cycle: hostile responses echo the Authorization header (the bearer
# token) into bodies, errorMessage, reason phrases and exception text, or issue malformed tokens
def hdr(req):
    return str(req.headers.get("Authorization", ""))
def resp_reason(status, body, reason):
    def f(req):
        r = _resp(req, status, body)
        r.reason = reason
        return r
    return f
def noted(exc, note):
    exc.add_note(note)
    return exc
def grouped(text):
    member = ValueError("inner")
    member.__cause__ = ValueError("cause " + text)
    exc = requests.exceptions.ConnectionError("conn")
    exc.__cause__ = ExceptionGroup("grp", [member])
    return exc
def syntax_with_text(text):
    exc = SyntaxError("bad")
    exc.text = text
    return exc
def suppressed_context(text):
    exc = requests.exceptions.ConnectionError("conn reset")
    exc.__context__ = syntax_with_text(text)
    exc.__suppress_context__ = True
    return exc
def wide_group(text):
    exc = requests.exceptions.ConnectionError("conn")
    exc.__cause__ = ExceptionGroup("wide", [ValueError("v%d" % i) for i in range(15)] + [syntax_with_text(text)])
    return exc
def deep_group(text):
    inner = ExceptionGroup("g0", [syntax_with_text(text)])
    for i in range(12):
        inner = ExceptionGroup("g%d" % (i + 1), [inner])
    exc = requests.exceptions.ConnectionError("conn")
    exc.__cause__ = inner
    return exc
now = datetime.now(timezone.utc)
LOGIN_OK = ok({"success": True, "errorCode": 0, "token": TOK2})
ACCOUNTS_OK = ok({"success": True, "errorCode": 0, "accounts": []})
TOKEN_ECHO = {
    "validate_api_failure_hdr": ([lambda req: _resp(req, 200, {"success": False, "errorCode": 1,
                                                               "errorMessage": "bad " + hdr(req)}),
                                  LOGIN_OK, ACCOUNTS_OK], old),
    "validate_bad_shape_hdr": ([lambda req: _resp(req, 200, {"success": "x" + hdr(req), "newToken": TOK2}),
                                LOGIN_OK, ACCOUNTS_OK], old),
    "validate_token_not_str": ([ok({"success": True, "errorCode": 0, "newToken": {"t": TOK2}}),
                                LOGIN_OK, ACCOUNTS_OK], old),
    "validate_http401_hdr": ([lambda req: _resp(req, 401, "expired " + hdr(req)), LOGIN_OK, ACCOUNTS_OK], old),
    "validate_transport_hdr": ([boom_with(lambda req: requests.exceptions.ConnectionError("reset " + hdr(req))),
                                LOGIN_OK, ACCOUNTS_OK], old),
    "validate_crlf_token": ([ok({"success": True, "errorCode": 0, "newToken": TOK2 + "\r\nX-Injected: 1"}),
                             LOGIN_OK, ACCOUNTS_OK], old),
    "reauth_crlf_token": ([ok({"success": False, "errorCode": 1}),
                           ok({"success": True, "errorCode": 0, "token": TOK2 + "\r\n"})], old),
    "http401_hdr_retry_echo": ([lambda req: _resp(req, 401, "expired " + hdr(req)), LOGIN_OK,
                                lambda req: _resp(req, 200, {"success": False, "errorCode": 9,
                                                             "errorMessage": "rejected " + hdr(req)})], now),
    "http401_reauth_fails": ([lambda req: _resp(req, 401, "expired"),
                              ok({"success": False, "errorCode": 3})], now),
    "http401_reason_hdr_reauth_fails": ([lambda req: resp_reason(401, "expired", "Denied " + hdr(req))(req),
                                         ok({"success": False, "errorCode": 3})], now),
    "data_transport_hdr": ([boom_with(lambda req: requests.exceptions.ConnectionError("reset " + hdr(req)))], now),
    "data_unexpected_hdr": ([boom_with(lambda req: RuntimeError("internal " + hdr(req)))], now),
    "data_http500_hdr": ([lambda req: _resp(req, 500, "server error for " + hdr(req))], now),
    "data_http500_reason_hdr": ([lambda req: resp_reason(500, "x", "Err " + hdr(req))(req)], now),
    "data_http400_hdr": ([lambda req: _resp(req, 400, {"title": "One or more validation errors occurred.",
                                                       "errors": {"x": ["bad " + hdr(req)]}})], now),
    "data_api_failure_hdr": ([lambda req: _resp(req, 200, {"success": False, "errorCode": 9,
                                                           "errorMessage": "rejected " + hdr(req)})], now),
    # after rotation the server echoes the retired token; and a data response echoes the configured username
    "http401_retry_echoes_retired": ([lambda req: _resp(req, 401, "expired"), LOGIN_OK,
                                      lambda req: _resp(req, 200, {"success": False, "errorCode": 9,
                                                                   "errorMessage": "old Bearer " + TOK1})], now),
    "data_api_failure_user": ([lambda req: _resp(req, 200, {"success": False, "errorCode": 9,
                                                            "errorMessage": "unknown user " + USER})], now),
    # interpretation failures and exception renderings beyond str/repr (second verification round)
    "data_http400_recursion_reason_hdr": ([lambda req: resp_reason(400, "[" * 200000 + "]" * 200000,
                                                                   "Bad " + hdr(req))(req)], now),
    "data_transport_note_hdr": ([boom_with(lambda req: noted(requests.exceptions.ConnectionError("conn reset"),
                                                             "note: " + hdr(req)))], now),
    "data_transport_group_hdr": ([boom_with(lambda req: grouped(hdr(req)))], now),
    "data_unexpected_syntaxerror_hdr": ([boom_with(lambda req: syntax_with_text(hdr(req)))], now),
    # third verification round: a node the top-level rendering does not show (suppressed context; a group member
    # beyond the display width; a member deeper than the display depth)
    "data_transport_suppressed_syntax_context_hdr": ([boom_with(lambda req: suppressed_context(hdr(req)))], now),
    "data_transport_wide_group_hdr": ([boom_with(lambda req: wide_group(hdr(req)))], now),
    "data_transport_deep_group_hdr": ([boom_with(lambda req: deep_group(hdr(req)))], now),
}
for kind, (plan, acquired) in TOKEN_ECHO.items():
    drive("token:" + kind, client_call(plan, acquired))
def direct_post(plan):
    def run():
        STUB_PLAN[:] = plan
        APIClient(TOK1, datetime.now(timezone.utc))._post_request("/api/Account/search", {})
    return run
# the interpretation of a failure itself fails (errors not a list): typed APIError, never a bare TypeError
drive("token:direct_interpretation_failure", direct_post([lambda req: resp_reason(
    400, {"title": "One or more validation errors occurred.", "errors": {"x": 5}}, "Bad " + hdr(req))(req)]))
drive("token:initial_crlf", lambda: APIClient(TOK1 + "\r\n", datetime.now(timezone.utc)))
STUB_PLAN[:] = [ok({"success": True, "errorCode": 0, "token": TOK2 + "\n"})]
drive("token:authenticate_crlf", authenticate)

# application login (password and verify key are credentials too)
STUB_PLAN[:] = [ok({"success": True, "errorCode": 0, "token": TOK2})]
drive("app:success", lambda: APIClient.initial_authenticate_app(USER, PASSWORD, "mmf-app", PASSWORD))
drive("app:invalid_request", lambda: APIClient.initial_authenticate_app(USER, [PASSWORD], "mmf-app", PASSWORD))
for kind, fn in ECHO.items():
    STUB_PLAN[:] = [fn]
    drive("app:" + kind, lambda: APIClient.initial_authenticate_app(USER, PASSWORD, "mmf-app", PASSWORD))

def bodies_with(secret):
    return sum(1 for _, _, b in STUB_CALLS
               if b and secret.encode() in (b if isinstance(b, bytes) else b.encode()))
with open(CORPUS, "w", encoding="utf-8") as fh:
    fh.write("\n".join(texts))
_mmf_result({"outcomes": outcomes, "texts": len(texts), "key_bodies": bodies_with(KEY),
             "password_bodies": bodies_with(PASSWORD), "calls": len(STUB_CALLS), "plan_left": len(STUB_PLAN),
             "chain_lengths": chain_lengths, "chain_types": chain_types, "auth_links": auth_links})
'''

# Wire counts. Credential paths: 26 loginKey bodies, 49 calls. TOKEN_ECHO adds 12 loginKey bodies (six validate_*
# cases, reauth_crlf_token, four http401_* cases, authenticate_crlf) and 42 calls (6x3 validate_*, 2 reauth_crlf,
# 3+3 http401_hdr_retry_echo/_retry_echoes_retired, 2+2 http401_reauth_fails/_reason, 11x1 data_*, 0 initial_crlf,
# 1 authenticate_crlf), plus 1 call for direct_interpretation_failure and 3 for the third-round data cases.
KEY_BODIES, CALLS = 26 + 12, 49 + 42 + 1 + 3

ECHO_KINDS = ("transport_echo", "unexpected_echo", "http400_echo", "http500_echo", "api_failure_echo",
              "bad_shape_echo", "not_json_echo", "json_list_echo")


def test_t_noleak(tmp_path):
    key, user, decoys = _sentinels()
    password, tok1, tok2 = decoys[-3], decoys[-2], decoys[-1]      # three more never-decoy sentinels
    decoys = decoys[:-3]
    corpus_path = tmp_path / "corpus.txt"
    proc, r = _run_child(TNOLEAK_CHILD, tmp_path, with_stub=True,
                         stdin_text=json.dumps({"key": key, "user": user, "password": password, "tok1": tok1,
                                                "tok2": tok2, "corpus": str(corpus_path)}))
    corpus = "\n".join([corpus_path.read_text(encoding="utf-8"), proc.stdout, proc.stderr])

    # the paths were actually driven, with the sentinels really in play on the wire
    o = r["outcomes"]
    assert all(o[k] == "ConfigurationError" for k in o if k.startswith(("invalid:", "refused:"))), o
    for k in ("auth:success", "reauth:success", "reauth:after_401", "app:success"):
        assert o[k] == "ok", (k, o[k])
    failures = ["auth:api_failure", "auth:http_401", "auth:transport_raises", "auth:unexpected_raises",
                "auth:bad_response_shape", "reauth:transport_raises", "reauth:api_failure", "app:invalid_request"]
    failures += ["%s:%s" % (p, k) for p in ("auth", "reauth", "app") for k in ECHO_KINDS]
    for k in failures:
        # get_accounts() wraps a re-authentication failure (already sanitized) in APIError
        want = ("AuthenticationError", "APIError") if k.startswith("reauth:") else ("AuthenticationError",)
        assert o[k] in want, (k, o[k])
    # credential-path failures chain to nothing (__cause__ and __context__ both empty)
    for k in failures:
        if k.startswith(("auth:", "app:")):
            assert r["chain_lengths"][k] == 1, (k, r["chain_lengths"][k])
    # no AuthenticationError anywhere carries a __cause__ or __context__ (auth, reauth, app, token paths)
    assert {k: v for k, v in r["auth_links"].items() if v} == {}, r["auth_links"]
    # token paths: the cycle recovers where it should, and fails typed where it should
    for k in ("validate_api_failure_hdr", "validate_bad_shape_hdr", "validate_token_not_str", "validate_http401_hdr",
              "validate_transport_hdr", "validate_crlf_token"):
        assert o["token:" + k] == "ok", (k, o["token:" + k])
    assert o["token:reauth_crlf_token"] == "APIError"
    # interpretation failures stay classified (an APIError subclass), never a bare RecursionError
    assert o["token:data_http400_recursion_reason_hdr"] == "APIHttpError", o["token:data_http400_recursion_reason_hdr"]
    assert o["token:direct_interpretation_failure"] == "APIError" \
        and r["chain_types"]["token:direct_interpretation_failure"] == ["APIError"], r["chain_types"]
    assert r["chain_types"]["token:reauth_crlf_token"] == ["APIError", "AuthenticationError"]
    assert o["token:initial_crlf"] == "ValueError" and o["token:authenticate_crlf"] == "AuthenticationError"
    # 401 with a failed re-authentication: the 401 is the cause, the AuthenticationError is not in the chain
    assert r["chain_types"]["token:http401_reauth_fails"] == ["APIHttpError", "HTTPError"]
    # a transport exception whose text carries the token is never chained
    for k in ("http401_reason_hdr_reauth_fails", "data_transport_hdr", "data_unexpected_hdr",
              "data_http500_reason_hdr", "data_http400_recursion_reason_hdr", "data_transport_note_hdr",
              "data_transport_group_hdr", "data_unexpected_syntaxerror_hdr",
              "data_transport_suppressed_syntax_context_hdr", "data_transport_wide_group_hdr",
              "data_transport_deep_group_hdr"):
        assert len(r["chain_types"]["token:" + k]) == 1, (k, r["chain_types"]["token:" + k])
    for k in ("http401_hdr_retry_echo", "http401_retry_echoes_retired", "data_api_failure_hdr", "data_http400_hdr",
              "data_http500_hdr", "data_api_failure_user"):
        assert o["token:" + k] not in ("ok",), k
    assert r["key_bodies"] == KEY_BODIES and r["password_bodies"] == 9 and r["calls"] == CALLS \
        and r["plan_left"] == 0, r
    assert r["texts"] > 100

    # validity: decoys never configured must not hit, otherwise the corpus collides with the alphabet
    decoy_hits = {i: _hits(corpus, d) for i, d in enumerate(decoys) if _hits(corpus, d)}
    assert decoy_hits == {}, "INVALID: corpus collides with the sentinel alphabet: %s" % decoy_hits
    # disclosure
    for label, secret in (("api_key", key), ("username", user), ("password", password), ("initial token", tok1),
                          ("issued token", tok2)):
        assert _hits(corpus, secret) == 0, "%s disclosure: %d 4-char windows" % (label, _hits(corpus, secret))


def test_t_noleak_scanner_calibration():
    key, user, decoys = _sentinels()
    assert len(key) == 40 and set(key) <= set(ALPHABET) and len(decoys) == 20
    assert key != user and key not in decoys and user not in decoys
    for d in decoys[:17]:
        for s in [key, user] + decoys[17:]:
            assert not _windows_of(d) & _windows_of(s)
    planted = "prefix " + key[10:14] + " suffix"
    assert _hits(planted, key) == 1          # one planted window is detected
    assert _hits(planted.lower(), key) == 0  # the match is case-sensitive, as specified
    assert _hits("sha256 0a1b2c3d4e5f6789 https://noleak.test/api/Auth/loginKey TOKENX", key) == 0
