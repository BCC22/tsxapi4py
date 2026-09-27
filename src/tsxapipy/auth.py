# tsxapipy/auth.py
import logging
from datetime import datetime
from typing import Tuple, Optional

from tsxapipy.config import get_settings, refuse_overrides
# DO NOT import from tsxapipy.api.client here for initial authentication logic.
from tsxapipy.api.exceptions import AuthenticationError, ConfigurationError
from tsxapipy.common.time_utils import UTC_TZ
from tsxapipy.api import schemas # For AuthLoginKeyRequest and AuthResponse Pydantic models
from tsxapipy.api.credential_http import build_payload, parse_auth_response, post_credential_request

logger = logging.getLogger(__name__)

KEY_LOGIN_ACTION = "Key authentication"


def _perform_initial_authentication_http_call(api_url: str, username: str, api_key: str) -> schemas.AuthResponse:
    """
    Performs the HTTP POST for key-based authentication and returns the validated response.

    The request carries the API key, so it is built, sent and decoded only through tsxapipy.api.credential_http:
    any failure raises AuthenticationError whose text holds no exception text, response body or request body, and
    which has no __cause__ or __context__.

    Args:
        api_url (str): Base URL, taken by the caller from the configured Settings.
        username (str): Username for authentication.
        api_key (str): API key for authentication.

    Returns:
        schemas.AuthResponse: A Pydantic model of the authentication response (success with a token).

    Raises:
        AuthenticationError: If authentication fails for any reason.
    """
    payload = build_payload(KEY_LOGIN_ACTION, schemas.AuthLoginKeyRequest, userName=username, apiKey=api_key)
    logger.debug("%s: POST %s/api/Auth/loginKey (payload keys: %s)", KEY_LOGIN_ACTION, api_url, sorted(payload))
    data = post_credential_request(KEY_LOGIN_ACTION, f"{api_url}/api/Auth/loginKey", payload, timeout=(10, 15))
    model = parse_auth_response(KEY_LOGIN_ACTION, data)
    logger.info("%s HTTP call successful.", KEY_LOGIN_ACTION)
    return model


def authenticate(username: Optional[str] = None,
                 api_key: Optional[str] = None) -> Tuple[Optional[str], Optional[datetime]]:
    """
    Authenticates with the TopStep API and returns (token, acquired_at_utc).

    Endpoints and credentials come only from the Settings installed with tsxapipy.config.configure()
    (MMF_SDK_CONFIG_EXPLICIT_1, C-3). The legacy ``username`` and ``api_key`` parameters are kept in the signature
    only so that old calls fail loudly: supplying either, by position or keyword, raises ConfigurationError.

    Raises:
        ConfigurationError: if tsxapipy is not configured, if a legacy parameter is supplied, or if the configured
            Settings carry no credentials.
        AuthenticationError: if the authentication attempt fails. Its message never contains credential material,
            exception text or response content, and it chains to nothing.
    """
    settings = get_settings()
    refuse_overrides(username=username, api_key=api_key)
    if not settings.has_credentials:
        raise ConfigurationError("the configured Settings carry no username/api_key; authentication is not possible")

    logger.info("Attempting key authentication.")
    unexpected: Optional[str] = None
    try:
        auth_response_model = _perform_initial_authentication_http_call(
            api_url=settings.api_url, username=settings.username, api_key=settings.api_key
        )
    except (AuthenticationError, ConfigurationError):
        logger.error("Authentication attempt failed.")
        raise
    except Exception as e:  # pylint: disable=broad-except
        unexpected = type(e).__name__
    if unexpected is not None:   # raised outside the except block: no __context__
        msg = f"An unexpected error occurred during the authentication process: {unexpected}"
        logger.error(msg)
        raise AuthenticationError(msg)
    token_acquired_time = datetime.now(UTC_TZ)
    logger.info(f"Authentication successful. Token acquired at: {token_acquired_time.isoformat()}")
    return auth_response_model.token, token_acquired_time
