# tsxapipy/config.py
"""Explicit configuration for tsxapipy (MMF_SDK_CONFIG_EXPLICIT_1, C-1 to C-5).

Importing this module has no side effects: it reads no environment variables, opens no files, loads no ``.env``,
emits no log records and changes no logging configuration. Endpoints and credentials exist only in a validated,
immutable :class:`Settings` installed once with :func:`configure`. Every SDK consumer obtains them from
:func:`get_settings` at call time; there is no default environment and no per-call override.

Typical use::

    from tsxapipy.config import settings_for, configure
    configure(settings_for("LIVE", username=..., api_key=...))
"""
import logging
import math
import threading
import types
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

# Endpoint table, carried over byte-for-byte from bf50e5d. Read-only.
URL_SETS = types.MappingProxyType({
    "LIVE": types.MappingProxyType({
        "api": "https://api.topstepx.com",
        "market_hub": "https://rtc.topstepx.com/hubs/market",
        "user_hub": "https://rtc.topstepx.com/hubs/user",
    }),
    "DEMO": types.MappingProxyType({
        "api": "https://gateway-api-demo.s2f.projectx.com",
        "market_hub": "https://gateway-rtc-demo.s2f.projectx.com/hubs/market",
        "user_hub": "https://gateway-rtc-demo.s2f.projectx.com/hubs/user",
    }),
})

# Unused legacy constant kept for compatibility (it was never derived from the environment).
API_BASE_URL = "https://api.tsxapi.com"

DEFAULT_TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES = 30
DEFAULT_TOKEN_LIFETIME_HOURS_VALUE = 23.5

ENVIRON_KEYS = ("TSXAPIPY_ENVIRONMENT", "TSXAPIPY_USERNAME", "TSXAPIPY_API_KEY", "TSXAPIPY_API_URL",
                "TSXAPIPY_MARKET_HUB_URL", "TSXAPIPY_USER_HUB_URL", "TSXAPIPY_CONTRACT_ID", "TSXAPIPY_ACCOUNT_ID")


def _config_error(message: str) -> Exception:
    # Imported lazily: tsxapipy.api imports this module, so a module-level import would be circular.
    from tsxapipy.api.exceptions import ConfigurationError  # pylint: disable=import-outside-toplevel
    return ConfigurationError(message)


def _check_url(name: str, value: Any) -> None:
    if not isinstance(value, str) or not value:
        raise _config_error("Settings.%s must be a non-empty string" % name)
    if value != value.strip() or any(c.isspace() for c in value):
        raise _config_error("Settings.%s must not contain whitespace" % name)
    parts = urlsplit(value)
    if parts.scheme != "https" or not parts.hostname:
        raise _config_error("Settings.%s must be an https:// URL with a host" % name)
    if "@" in parts.netloc:
        raise _config_error("Settings.%s must not contain userinfo" % name)


def _validate(s: "Settings") -> None:
    """The single validator (C-2). Messages never contain credential values."""
    if s.environment not in URL_SETS:
        raise _config_error("Settings.environment must be one of %s" % sorted(URL_SETS))
    for name in ("api_url", "market_hub_url", "user_hub_url"):
        _check_url(name, getattr(s, name))
    for name in ("username", "api_key"):
        v = getattr(s, name)
        if v is not None and (not isinstance(v, str) or not v or v != v.strip()):
            raise _config_error("Settings.%s must be None or a non-empty string without surrounding whitespace"
                                % name)
    if (s.username is None) != (s.api_key is None):
        raise _config_error("Settings.username and Settings.api_key must both be set or both be None")
    if s.contract_id is not None and (not isinstance(s.contract_id, str) or not s.contract_id.strip()):
        raise _config_error("Settings.contract_id must be None or a non-empty string")
    if s.account_id is not None and (isinstance(s.account_id, bool) or not isinstance(s.account_id, int)
                                     or s.account_id <= 0):
        raise _config_error("Settings.account_id must be None or a positive int")
    m = s.token_expiry_safety_margin_minutes
    if isinstance(m, bool) or not isinstance(m, int) or m <= 0:
        raise _config_error("Settings.token_expiry_safety_margin_minutes must be a positive int")
    h = s.default_token_lifetime_hours
    if isinstance(h, bool) or not isinstance(h, (int, float)) or not math.isfinite(h) or not h > 0:
        raise _config_error("Settings.default_token_lifetime_hours must be a positive number")
    if m >= h * 60:
        raise _config_error("Settings.token_expiry_safety_margin_minutes must be shorter than the token lifetime")


@dataclass(frozen=True)
class Settings:
    """Validated, immutable SDK configuration. Credentials are excluded from repr()."""
    environment: str
    api_url: str
    market_hub_url: str
    user_hub_url: str
    username: Optional[str] = field(default=None, repr=False)
    api_key: Optional[str] = field(default=None, repr=False)
    contract_id: Optional[str] = None
    account_id: Optional[int] = None
    token_expiry_safety_margin_minutes: int = DEFAULT_TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES
    default_token_lifetime_hours: float = DEFAULT_TOKEN_LIFETIME_HOURS_VALUE

    def __post_init__(self) -> None:
        _validate(self)

    @property
    def has_credentials(self) -> bool:
        return self.username is not None and self.api_key is not None


def settings_for(environment: str, *, username: Optional[str] = None, api_key: Optional[str] = None,
                 contract_id: Optional[str] = None, account_id: Optional[int] = None,
                 api_url: Optional[str] = None, market_hub_url: Optional[str] = None,
                 user_hub_url: Optional[str] = None,
                 token_expiry_safety_margin_minutes: int = DEFAULT_TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES,
                 default_token_lifetime_hours: float = DEFAULT_TOKEN_LIFETIME_HOURS_VALUE) -> Settings:
    """Build Settings for an environment. An endpoint argument that is omitted (None) takes the URL_SETS value; an
    endpoint argument that is supplied is validated like any other value (an empty string is invalid)."""
    if not isinstance(environment, str) or environment not in URL_SETS:
        raise _config_error("environment must be one of %s" % sorted(URL_SETS))
    row = URL_SETS[environment]
    return Settings(
        environment=environment,
        api_url=row["api"] if api_url is None else api_url,
        market_hub_url=row["market_hub"] if market_hub_url is None else market_hub_url,
        user_hub_url=row["user_hub"] if user_hub_url is None else user_hub_url,
        username=username, api_key=api_key, contract_id=contract_id, account_id=account_id,
        token_expiry_safety_margin_minutes=token_expiry_safety_margin_minutes,
        default_token_lifetime_hours=default_token_lifetime_hours,
    )


def settings_from_environ(mapping: Mapping[str, str]) -> Settings:
    """Build Settings from the TSXAPIPY_* entries of the given mapping (for example a copy of os.environ). Only keys
    beginning with TSXAPIPY_ are examined; an unrecognised TSXAPIPY_* key is refused; TSXAPIPY_ENVIRONMENT is
    required. This function never reads the process environment itself and never reads a file."""
    keys = [k for k in mapping.keys() if isinstance(k, str) and k.startswith("TSXAPIPY_")]
    unknown = sorted(k for k in keys if k not in ENVIRON_KEYS)
    if unknown:
        raise _config_error("unrecognised TSXAPIPY_* variable(s): %s" % unknown)
    if "TSXAPIPY_ENVIRONMENT" not in keys:
        raise _config_error("TSXAPIPY_ENVIRONMENT is required")
    acct = mapping.get("TSXAPIPY_ACCOUNT_ID")
    if acct is not None:
        # Parsed without try/except so that no exception carrying the raw value is chained to the error raised here.
        text = acct.strip() if isinstance(acct, str) else ""
        if not (text.isascii() and text.isdigit()):
            raise _config_error("TSXAPIPY_ACCOUNT_ID must be a positive integer")
        acct = int(text)
    return settings_for(
        mapping["TSXAPIPY_ENVIRONMENT"],
        username=mapping.get("TSXAPIPY_USERNAME"), api_key=mapping.get("TSXAPIPY_API_KEY"),
        contract_id=mapping.get("TSXAPIPY_CONTRACT_ID"), account_id=acct,
        api_url=mapping.get("TSXAPIPY_API_URL"), market_hub_url=mapping.get("TSXAPIPY_MARKET_HUB_URL"),
        user_hub_url=mapping.get("TSXAPIPY_USER_HUB_URL"),
    )


_LOCK = threading.Lock()
_SETTINGS: Optional[Settings] = None


def configure(settings: Settings) -> Settings:
    """Install the process-wide Settings once. Re-validates (C-2). A second call with equal settings is a no-op; with
    different settings it raises."""
    global _SETTINGS  # pylint: disable=global-statement
    if type(settings) is not Settings:  # pylint: disable=unidiomatic-typecheck
        raise _config_error("configure() requires a tsxapipy.config.Settings instance")
    _validate(settings)
    with _LOCK:
        if _SETTINGS is None:
            _SETTINGS = settings
        elif _SETTINGS != settings:
            raise _config_error("tsxapipy is already configured with different settings")
        return _SETTINGS


def get_settings() -> Settings:
    """Return the configured Settings, or raise ConfigurationError if configure() has not been called."""
    s = _SETTINGS
    if s is None:
        raise _config_error("tsxapipy is not configured; call tsxapipy.config.configure(...) first")
    return s


def is_configured() -> bool:
    return _SETTINGS is not None


def refuse_overrides(**supplied: Any) -> None:
    """C-3: legacy per-call endpoint/credential parameters are refused when not None (by position or keyword)."""
    bad = sorted(k for k, v in supplied.items() if v is not None)
    if bad:
        raise _config_error("per-call %s refused: pass endpoints and credentials via configure()" % ", ".join(bad))


# C-4: legacy module attributes, served from the configured Settings at access time (PEP 562). They raise
# ConfigurationError when unconfigured, so an import-order error fails at the first access.
_LEGACY = {
    "API_URL": lambda s: s.api_url,
    "MARKET_HUB_URL": lambda s: s.market_hub_url,
    "USER_HUB_URL": lambda s: s.user_hub_url,
    "USERNAME": lambda s: s.username,
    "API_KEY": lambda s: s.api_key,
    "CONTRACT_ID": lambda s: s.contract_id,
    "ACCOUNT_ID_TO_WATCH": lambda s: s.account_id,
    "ACCOUNT_ID_TO_WATCH_STR": lambda s: None if s.account_id is None else str(s.account_id),
    "TRADING_ENV_SETTING": lambda s: s.environment,
    "TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES": lambda s: s.token_expiry_safety_margin_minutes,
    "DEFAULT_TOKEN_LIFETIME_HOURS": lambda s: s.default_token_lifetime_hours,
}


def __getattr__(name: str) -> Any:
    getter = _LEGACY.get(name)
    if getter is None:
        raise AttributeError("module %r has no attribute %r" % (__name__, name))
    return getter(get_settings())
