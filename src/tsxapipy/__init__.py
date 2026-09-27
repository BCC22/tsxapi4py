# tsxapipy/__init__.py

"""
tsxapipy - Python library for interacting with the TopStep API.

This package provides tools for authentication, data retrieval, and real-time streaming
of market data from the TopStep API.
"""

# Version information
__version__ = '0.4.0'

# Import key components for easier access
from .auth import authenticate
from .api.client import APIClient, MAX_BARS_PER_REQUEST
from .api.contract_utils import get_futures_contract_details
from .real_time import DataStream, UserHubStream, StreamConnectionState, SubscriptionState, UserHubLivenessSnapshot
from .pipeline import LiveCandleAggregator, DataManager
from .trading import ( # <--- IMPORT FROM .trading
    OrderPlacer,
    ORDER_STATUS_TO_STRING_MAP,
    ORDER_STATUS_FILLED,
    ORDER_STATUS_CANCELLED,
    ORDER_STATUS_REJECTED,
    ORDER_STATUS_WORKING
    # Add other ORDER_STATUS_* constants if needed by examples or public API
)

from .api import schemas as api_schemas
from .common.time_utils import UTC_TZ
from .config import (  # explicit configuration API (MMF_SDK_CONFIG_EXPLICIT_1)
    Settings,
    settings_for,
    settings_from_environ,
    configure,
    get_settings,
    is_configured,
    URL_SETS,
)

from .api.exceptions import (
    APIError,
    AuthenticationError,
    ConfigurationError,
    LibraryError,
    APIResponseParsingError,
    ContractNotFoundError,
    InvalidParameterError,
    OrderNotFoundError,
    OrderRejectedError,
    MarketClosedError
)

# Export key components
__all__ = [
    'authenticate',
    'APIClient',
    'MAX_BARS_PER_REQUEST', 
    'get_futures_contract_details',
    'DataStream',
    'UserHubStream',
    'StreamConnectionState',
    'SubscriptionState',
    'UserHubLivenessSnapshot',
    'LiveCandleAggregator',
    'DataManager',
    'OrderPlacer', 
    'api_schemas', 
    'UTC_TZ', 
    'Settings',
    'settings_for',
    'settings_from_environ',
    'configure',
    'get_settings',
    'is_configured',
    'URL_SETS',

    # Exported Exceptions
    'APIError',
    'AuthenticationError',
    'ConfigurationError',
    'LibraryError',
    'APIResponseParsingError',
    'ContractNotFoundError',
    'InvalidParameterError',
    'OrderNotFoundError',
    'OrderRejectedError',
    'MarketClosedError',

    # Exported Order Status Constants
    'ORDER_STATUS_TO_STRING_MAP',   # <--- ADD
    'ORDER_STATUS_FILLED',          # <--- ADD
    'ORDER_STATUS_CANCELLED',       # <--- ADD
    'ORDER_STATUS_REJECTED',        # <--- ADD
    'ORDER_STATUS_WORKING',         # <--- ADD
]


# Legacy configuration re-exports, served lazily from the configured Settings (PEP 562). They are no longer
# evaluated at import time and are deliberately absent from __all__, so `import tsxapipy` and
# `from tsxapipy import *` succeed before configure(); accessing one of these names before configure() raises
# ConfigurationError.
_LEGACY_CONFIG_EXPORTS = {
    'DEFAULT_CONFIG_CONTRACT_ID': 'CONTRACT_ID',
    'DEFAULT_CONFIG_ACCOUNT_ID_TO_WATCH': 'ACCOUNT_ID_TO_WATCH_STR',
    'TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES': 'TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES',
}


def __getattr__(name):
    target = _LEGACY_CONFIG_EXPORTS.get(name)
    if target is None:
        raise AttributeError("module %r has no attribute %r" % (__name__, name))
    from . import config as _config  # pylint: disable=import-outside-toplevel
    return getattr(_config, target)
