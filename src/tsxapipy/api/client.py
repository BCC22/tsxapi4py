"""
API client module for tsxapipy.

This module provides the APIClient class for making API requests.
"""

import logging
import time
import json # Added import for json
from collections import deque
from datetime import datetime, timedelta, timezone # Added timezone for _check_token_expiry
from typing import Dict, Any, Optional, Tuple, List, Union

import requests
from pydantic import ValidationError # ADDED: Import Pydantic's ValidationError

# Assuming library_version is defined somewhere, e.g., in __init__.py or hardcoded
try:
    from tsxapipy import __version__ as library_version
except ImportError:
    library_version = "0.0.0-unknown"


from tsxapipy.config import get_settings, refuse_overrides
from tsxapipy.common.time_utils import UTC_TZ
from tsxapipy.api.exceptions import (
    APIError, AuthenticationError, APIHttpError, APIResponseParsingError,
    InvalidParameterError, RateLimitExceededError, LibraryError, ConfigurationError,
    APITimeoutError, APIResponseError # Ensure all needed exceptions are imported
)
from .error_mapper import map_api_error_response
# Ensure schemas is imported correctly relative to client.py
# If client.py is in tsxapipy/api/, and schemas.py is also in tsxapipy/api/, then:
from . import schemas
from .credential_http import (
    WITHHELD, build_payload, exception_discloses, field_locations, numeric_code, parse_auth_response,
    post_credential_request, secret_windows, token_is_well_formed, withhold,
)
# If client.py is in tsxapipy/ and schemas.py is in tsxapipy/api/, then:
# from .api import schemas (this was in your original prompt, looks correct if client.py is one level up)
# Given the traceback, schemas seems to be in tsxapipy/api/schemas.py, and client.py is tsxapipy/api/client.py
# So, `from . import schemas` or `from tsxapipy.api import schemas` should work if structure is standard.
# Let's assume `from . import schemas` is correct if client.py is inside the `api` package.
# For robustness, if your project structure places client.py outside `api` but `schemas` inside `api`:
# from tsxapipy.api import schemas as api_schemas_module # then use api_schemas_module.MyModel

logger = logging.getLogger(__name__)

MAX_BARS_PER_REQUEST = 1000

PROJECTX_STATUS_OPEN = 1
PROJECTX_STATUS_FILLED = 2
PROJECTX_STATUS_CANCELLED = 3
PROJECTX_STATUS_EXPIRED = 4
PROJECTX_STATUS_REJECTED = 5
PROJECTX_STATUS_PENDING = 6
PROJECTX_LIVE_ORDER_STATUSES = {PROJECTX_STATUS_OPEN, PROJECTX_STATUS_PENDING}
PROJECTX_CONFIRMED_TERMINAL_STATUSES = {
    PROJECTX_STATUS_CANCELLED,
    PROJECTX_STATUS_EXPIRED,
    PROJECTX_STATUS_REJECTED,
}

# REMOVED: Standalone _perform_initial_authentication(self) function.
# The APIClient constructor now expects an initial token.
# Re-authentication is handled by _perform_re_authentication_internal.

# pylint: disable=too-many-instance-attributes, too-many-arguments
class APIClient:
    """
    A client for interacting with the TopStep (ProjectX) HTTP REST API.
    Manages session token, re-authentication, request retries, and error mapping.
    Uses Pydantic models for request/response validation and data structuring.
    """
    def __init__(self, initial_token: str, token_acquired_at: datetime,
                 api_base_url: Optional[str] = None,
                 connect_timeout_sec: float = 10.0, # Default connect timeout
                 read_timeout_sec: float = 30.0,    # Default read timeout
                 reauth_username: Optional[str] = None,
                 reauth_api_key: Optional[str] = None,
                 default_token_lifetime_hours: Optional[float] = None
                ):
        """
        Initializes the APIClient.

        Args:
            initial_token (str): The initial authentication token.
            token_acquired_at (datetime): UTC datetime when the initial_token was acquired.
            api_base_url: REFUSED when not None (C-3). The base URL comes from the configured Settings.
            connect_timeout_sec (float): Timeout for establishing a connection.
            read_timeout_sec (float): Timeout for receiving data after connection.
            reauth_username: REFUSED when not None (C-3). Re-authentication reads the configured Settings.
            reauth_api_key: REFUSED when not None (C-3).
            default_token_lifetime_hours (Optional[float]): Assumed token lifetime; None uses the configured
                Settings value.
        """
        settings = get_settings()
        refuse_overrides(api_base_url=api_base_url, reauth_username=reauth_username, reauth_api_key=reauth_api_key)
        if default_token_lifetime_hours is None:
            default_token_lifetime_hours = settings.default_token_lifetime_hours
        elif isinstance(default_token_lifetime_hours, bool) or \
                not isinstance(default_token_lifetime_hours, (int, float)) or not default_token_lifetime_hours > 0:
            raise ValueError("default_token_lifetime_hours must be a positive number or None.")
        if not initial_token:
            raise ValueError("APIClient requires an initial_token.")
        if not token_is_well_formed(initial_token):
            raise ValueError("APIClient requires an initial_token that is a well-formed header value.")
        if not isinstance(token_acquired_at, datetime):
            raise ValueError("APIClient requires token_acquired_at to be a datetime object.")
        if token_acquired_at.tzinfo is None or token_acquired_at.tzinfo.utcoffset(token_acquired_at) != timedelta(0):
            # Ensure it's UTC. If naive, assume UTC and localize. If aware but not UTC, convert.
            if token_acquired_at.tzinfo is None:
                logger.warning("APIClient: token_acquired_at was naive, localizing to UTC.")
                token_acquired_at = UTC_TZ.localize(token_acquired_at)
            else:
                logger.warning(f"APIClient: token_acquired_at was {token_acquired_at.tzinfo}, converting to UTC.")
                token_acquired_at = token_acquired_at.astimezone(UTC_TZ)

        self.base_url = settings.api_url
        self.session = requests.Session()
        
        self.connect_timeout = connect_timeout_sec
        self.read_timeout = read_timeout_sec

        self._token = initial_token
        self._retired_tokens = deque(maxlen=8)   # previous tokens, withheld from disclosed text like the current one
        self._token_acquired_at = token_acquired_at
        self._token_lifetime = timedelta(hours=default_token_lifetime_hours)

        self._update_headers()

        logger.info("APIClient initialized. Base URL: %s. Token acquired: %s",
                    self.base_url, self._token_acquired_at.isoformat())

    def _check_token_expiry(self): # This method seems to be from an older version/approach
        """
        DEPRECATED or INTERNAL USE ONLY if still relevant to a specific auth flow.
        Prefer _is_token_nearing_expiry and _ensure_valid_token for main logic.
        Check if the token is expired and refresh it if necessary.
        """
        # This method's original implementation in the prompt uses self.token_expiry_time
        # which is not set up by the new __init__. The new __init__ uses _token_lifetime.
        # If this method is still called, it needs to be aligned with _is_token_nearing_expiry logic.
        # For now, let's assume it's not the primary token check mechanism.
        # If it is, it needs to use self._token_acquired_at and self._token_lifetime.
        now = datetime.now(timezone.utc) # Use timezone.utc for direct comparison if needed
        
        # Calculate effective expiry based on acquisition time and lifetime
        # This is similar to _is_token_nearing_expiry logic
        safety_margin = timedelta(minutes=get_settings().token_expiry_safety_margin_minutes)
        effective_expiry_time = self._token_acquired_at + self._token_lifetime - safety_margin

        if now >= effective_expiry_time:
            logger.info("Token is considered expired or nearing expiry by _check_token_expiry. Refreshing...")
            caught: Optional[BaseException] = None
            try:
                self._perform_re_authentication_internal()
            except Exception as e:  # pylint: disable=broad-except
                caught = e
            if caught is not None:   # raised outside the except block: no __context__
                failure = "%s: %s" % (type(caught).__name__, self._safe(caught))
                logger.error("Failed to refresh token via _check_token_expiry: %s", failure)
                raise AuthenticationError("Failed to refresh token: %s" % failure)
            logger.info("Token refreshed by _check_token_expiry. New expiry check time based on lifetime.")


    def _disclosure_windows(self):
        """4-character windows of the current and retired tokens and of the configured credentials."""
        values = [self._token, *self._retired_tokens]
        try:
            settings = get_settings()
            values += [settings.username, settings.api_key]
        except Exception:  # pylint: disable=broad-except
            pass
        return secret_windows(*values)

    def _safe(self, text, windows=None) -> str:
        """``text`` as str, or WITHHELD when it shares a 4-character window with a token or credential."""
        return withhold(text, self._disclosure_windows() if windows is None else windows)

    def _set_token(self, token: str):
        """Install a new (already format-checked) token; the previous one is retired, not forgotten."""
        if self._token and token != self._token:
            self._retired_tokens.append(self._token)
        self._token = token
        self._update_headers()

    def _update_headers(self):
        """Updates session headers with the current token and standard headers."""
        self.session.headers.update({
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": f"tsxapipy/{library_version}"
        })

    @property # CHANGED: Made this a property
    def current_token(self) -> str:
        """
        Returns the current API token, ensuring it's valid and refreshed if necessary.
        This is the preferred way for external components (like DataStream) to get the token.
        """
        self._ensure_valid_token() # This handles expiry check and re-authentication
        return self._token

    def _is_token_nearing_expiry(self) -> bool:
        """Checks if the current token is nearing its expiry time."""
        safety_margin = timedelta(minutes=get_settings().token_expiry_safety_margin_minutes)
        # Ensure _token_lifetime is a timedelta, which it is from __init__
        effective_expiry_time = self._token_acquired_at + self._token_lifetime - safety_margin
        is_nearing = datetime.now(UTC_TZ) >= effective_expiry_time
        if is_nearing:
            logger.info(
                "Token nearing expiry. Current time: %s, Effective token check time: %s",
                datetime.now(UTC_TZ).isoformat(),
                effective_expiry_time.isoformat()
            )
        return is_nearing

    def _perform_re_authentication_internal(self):
        """Performs full re-authentication using /api/Auth/loginKey.

        Credentials are read from the configured Settings at call time (N2-3). The request carries the API key, so it
        goes through tsxapipy.api.credential_http (on this client's session): failures raise AuthenticationError with
        no credential material, exception text or response content, chained to nothing."""
        action_desc = "APIClient re-authentication with key"
        logger.info("Attempting APIClient re-authentication using /api/Auth/loginKey...")
        settings = get_settings()
        if not settings.has_credentials:
            raise AuthenticationError(
                "Re-authentication credentials are not available in the configured Settings."
            )
        login_key_payload = build_payload(action_desc, schemas.AuthLoginKeyRequest,
                                          userName=settings.username, apiKey=settings.api_key)
        data = post_credential_request(action_desc, f"{self.base_url}/api/Auth/loginKey", login_key_payload,
                                       timeout=(self.connect_timeout, self.read_timeout), session=self.session)
        auth_response_model = parse_auth_response(action_desc, data)   # the token is checked well-formed there
        self._set_token(auth_response_model.token)
        self._token_acquired_at = datetime.now(UTC_TZ)
        logger.info(
            "APIClient re-authenticated successfully with key. New token acquired at: %s",
            self._token_acquired_at.isoformat()
        )

    def _validate_current_token_internal(self) -> bool:
        """Validates the current token via `/api/Auth/validate`.

        The request carries the bearer token and the response may carry a new one, so nothing server-controlled is
        logged except through the disclosure guard, no pydantic error text (which repeats input values) is logged,
        and an issued token is installed only if it is a well-formed header value. Any failure returns False.
        Exception handlers here only bind names; everything else happens outside them."""
        logger.info("Validating current token via /api/Auth/validate...")
        response_dict: Any = None
        caught: Optional[BaseException] = None
        try:
            response_dict = self._post_request("/api/Auth/validate", {},
                                               is_validation_or_reauth_call=True,
                                               per_request_timeout_override=(self.connect_timeout, 10.0))
        except Exception as e:  # pylint: disable=broad-except
            caught = e
        if caught is not None:
            if isinstance(caught, APIHttpError):
                failure = "HTTP error %s: %s" % (caught.status_code, self._safe(caught))
            elif isinstance(caught, APIError):
                failure = "%s: %s" % (type(caught).__name__, self._safe(caught))
            else:
                failure = "unexpected %s" % type(caught).__name__
            logger.warning("Token validation via /validate failed (%s). Assuming token is invalid.", failure)
            return False

        model: Optional[schemas.AuthValidateResponse] = None
        try:
            model = schemas.AuthValidateResponse.model_validate(response_dict)
        except Exception as e:  # pylint: disable=broad-except
            caught = e
        if caught is not None:
            if isinstance(caught, ValidationError):
                failure = "response did not match the expected schema (fields: %s)" % field_locations(caught)
            else:
                failure = "response could not be validated (%s)" % type(caught).__name__
            logger.error("Failed to validate /Auth/validate response: %s", failure)
            return False

        if not model.success:
            code = numeric_code(getattr(model, "error_code", None))
            logger.warning("Token validation via /validate returned success=false (errorCode %s): %s",
                           code if code is not None else "unavailable",
                           self._safe(getattr(model, "error_message", None) or "Unknown validation error"))
            return False
        new_token = model.new_token
        if new_token and new_token != self._token:
            if not token_is_well_formed(new_token):
                logger.error("Token validation: the issued token is not a well-formed header value; "
                             "treating the current token as invalid.")
                return False
            logger.info("New token received from /validate. Updating client token.")
            self._set_token(new_token)
            self._token_acquired_at = datetime.now(UTC_TZ)
        else:
            logger.debug("Token confirmed valid by /validate, no new token issued. Refreshing client-side acquisition time.")
            self._token_acquired_at = datetime.now(UTC_TZ)
        return True

    def _ensure_valid_token(self):
        """Ensures the current token is valid by checking expiry and re-authenticating if needed."""
        if self._is_token_nearing_expiry():
            logger.info("Token is nearing expiry. Proceeding with validation/re-authentication cycle...")
            # Attempt to validate first. If validation itself provides a new token or confirms validity, great.
            # If validation fails or indicates the token is bad, then do a full re-auth.
            if not self._validate_current_token_internal():
                logger.info("Token validation failed or indicated invalid. Performing full re-authentication with API key.")
                self._perform_re_authentication_internal() # This uses API key
            else:
                logger.info("Token successfully validated or refreshed via /validate endpoint.")
        else:
            logger.debug("Token is current and not nearing expiry. No validation/re-auth cycle triggered now.")


    def _post_request(self, endpoint: str, payload_dict: Dict[str, Any],
                      is_validation_or_reauth_call: bool = False,
                      per_request_timeout_override: Optional[Tuple[float, float]] = None,
                      allow_retry: bool = True,
                     ) -> Dict[str, Any]:
        """Internal method to make POST requests. Payload is already a dict.

        allow_retry=False disables 401 token-refresh replay (mutating order paths).

        Disclosure (MMF_SDK_CONFIG_EXPLICIT_1): server-controlled text -- response bodies, errorMessage, reason
        phrases, exception text -- is logged or raised only through the disclosure guard, which withholds any text
        sharing a 4-character window with the current or a retired token or a configured credential. The exception
        handler only binds the caught exception; interpretation happens outside it, inside a guard that turns any
        failure of the interpretation itself into APIError. Every exception is raised outside the except blocks
        (empty __context__); __cause__ is the transport exception only when nothing it renders discloses.
        """
        if not is_validation_or_reauth_call:
            self._ensure_valid_token()

        request_url = f"{self.base_url}{endpoint}"
        action_desc = f"APIClient POST to {endpoint}"
        effective_timeout = per_request_timeout_override if per_request_timeout_override is not None \
                            else (self.connect_timeout, self.read_timeout)

        # Never log any part of the bearer token; record only whether an Authorization header is set.
        log_auth_hdr_display = "present" if self.session.headers.get("Authorization") else ""
        logger.debug(
            "%s: URL='%s', Timeout=(%s, %s), TokenUsed: %s, PayloadKeys:'%s'",
            action_desc, request_url, effective_timeout[0], effective_timeout[1],
            log_auth_hdr_display or "None", list(payload_dict.keys())
        )
        windows = self._disclosure_windows()

        def safe(text):
            return withhold(text, windows)

        response: Optional[requests.Response] = None
        response_data: Any = None
        caught: Optional[BaseException] = None
        try:
            response = self.session.post(request_url, json=payload_dict, timeout=effective_timeout)
            response.raise_for_status()
            response_data = response.json()
        except Exception as e:  # pylint: disable=broad-except
            caught = e

        pending: Optional[Exception] = None
        cause: Optional[BaseException] = caught
        reauth_after_401 = False
        interpretation_failure: Optional[BaseException] = None
        try:
            if caught is not None:
                pending, reauth_after_401 = self._interpret_post_failure(
                    caught, response, endpoint, action_desc, request_url, is_validation_or_reauth_call, allow_retry,
                    windows)
            elif not isinstance(response_data, dict):
                pending = APIError(f"Unexpected Python error processing API call for {action_desc}: "
                                   f"response is not a JSON object")
            elif response_data.get("success") is True:
                logger.debug("%s successful (API indicated success:true).", action_desc)
                return response_data
            else:   # the API returned success=false
                err_msg_api = response_data.get('errorMessage')
                err_code_api = response_data.get('errorCode')
                logger.error(
                    "%s reported API failure (success:false): Msg='%s', Code='%s'. Full Response: %s",
                    action_desc, safe(err_msg_api or 'N/A'), safe(str(err_code_api)), safe(response_data)
                )
                if safe(response_data) == WITHHELD:
                    pending = APIResponseError(f"API call to {endpoint} returned success=false: {WITHHELD}",
                                               error_code=numeric_code(err_code_api))
                else:
                    pending = map_api_error_response(endpoint, response_data) or APIResponseError(
                        err_msg_api or f"API call to {endpoint} returned success=false with unmapped errorCode: "
                                       f"{str(err_code_api)}",
                        error_code=err_code_api, raw_response=response_data)
        except Exception as e:  # pylint: disable=broad-except
            interpretation_failure = e
        if interpretation_failure is not None:   # the interpretation itself failed: typed, text-free, unchained
            logger.error("Unexpected Python error interpreting the response to %s: %s", action_desc,
                         type(interpretation_failure).__name__)
            pending, cause, reauth_after_401 = APIError(
                f"Unexpected Python error processing API call for {action_desc}: "
                f"{type(interpretation_failure).__name__}"), None, False

        if reauth_after_401:   # outside every except block: nothing raised here has the 401 as __context__
            logger.warning("Received 401 Unauthorized for %s. Attempting re-authentication.", action_desc)
            reauth_err: Optional[AuthenticationError] = None
            try:
                self._perform_re_authentication_internal()
            except AuthenticationError as e:
                reauth_err = e
            if reauth_err is None:
                logger.info("Retrying %s once after successful re-authentication.", action_desc)
                return self._post_request(endpoint, payload_dict,
                                          is_validation_or_reauth_call=False,
                                          per_request_timeout_override=effective_timeout,
                                          allow_retry=False)
            reauth_failure = safe(reauth_err)
            logger.error("Re-authentication after 401 failed for %s: %s", action_desc, reauth_failure)
            pending = APIHttpError(401, f"Original 401 error for {action_desc}, re-authentication also failed: "
                                        f"{reauth_failure}")

        if cause is not None and not exception_discloses(cause, windows):
            raise pending from cause
        raise pending

    def _interpret_post_failure(self, e, response, endpoint, action_desc, request_url, is_validation_or_reauth_call,
                                allow_retry, windows):
        """-> (exception to raise or None, re-authenticate-after-401?). Called outside any except block; logs only
        guarded text. Any exception it raises is converted by the caller into a text-free APIError."""
        def safe(text):
            return withhold(text, windows)
        # exc_info is the exception object itself (never True, which would render whatever sys.exc_info() holds in
        # the caller), and only when nothing it renders discloses
        exc_info = e if not exception_discloses(e, windows) else None
        if isinstance(e, requests.exceptions.HTTPError):
            status = e.response.status_code if e.response is not None else 0
            err_text = safe(e.response.text if e.response is not None else "No response body")
            resp_hdrs = dict(e.response.headers) if e.response is not None else {}
            logger.error("HTTP error during %s: Status Code %s - Response Text: %s",
                         action_desc, status or 'N/A', err_text)
            if status == 400:   # ASP.NET validation errors
                error_data_dict: Any = None
                parse_failed = False
                try:
                    error_data_dict = e.response.json()
                except Exception:  # pylint: disable=broad-except
                    parse_failed = True
                if not parse_failed and isinstance(error_data_dict, dict) and "errors" in error_data_dict \
                        and isinstance(error_data_dict.get("title"), str) \
                        and "validation errors occurred" in error_data_dict["title"].lower() \
                        and isinstance(error_data_dict.get("errors"), dict):
                    error_messages = [
                        f"Field '{field}': {'; '.join(str(m) for m in messages)}"
                        for field, messages in error_data_dict["errors"].items()
                    ]
                    detailed_error_message = "API Validation Error: " + " | ".join(error_messages)
                    if safe(detailed_error_message) == WITHHELD or safe(error_data_dict) == WITHHELD:
                        return InvalidParameterError("API Validation Error: " + WITHHELD, error_code=400), False
                    return InvalidParameterError(detailed_error_message, error_code=400,
                                                 raw_response=error_data_dict), False
                logger.warning("APIClient: HTTP 400 for %s, body is not a recognized ASP.NET validation error "
                               "structure. Body: %s", action_desc, err_text[:200])
            if status == 401 and not is_validation_or_reauth_call and allow_retry:
                return None, True
            if status == 429:
                return RateLimitExceededError(f"Rate limit (HTTP 429) for {action_desc}.", error_code=429), False
            return APIHttpError(status, safe(str(e))), False
        if isinstance(e, requests.exceptions.RetryError):  # rare: the session has no retries configured
            original_cause = safe(e.args[0] if e.args else e)
            logger.error("Max retries exceeded for %s. Last error: %s", action_desc, original_cause)
            return APIError(f"Max retries exceeded for {action_desc}. Last error: {original_cause}"), False
        if isinstance(e, requests.exceptions.Timeout):
            logger.error("Timeout during %s to %s: %s", action_desc, request_url, safe(e))
            return APITimeoutError(f"Timeout during {action_desc}."), False
        if isinstance(e, requests.exceptions.RequestException):
            logger.error("Request exception during %s: %s", action_desc, safe(e), exc_info=exc_info)
            return APIError(f"Request exception during {action_desc}: {safe(e)}"), False
        if isinstance(e, json.JSONDecodeError):
            resp_text = safe(response.text if response is not None and hasattr(response, "text") else "N/A")
            status_code_str = str(response.status_code) if response is not None else 'N/A'
            logger.error("Failed to decode JSON from %s (HTTP status %s): %s. Resp: %s",
                         action_desc, status_code_str, safe(e), resp_text[:500])
            return APIResponseParsingError(
                f"Invalid JSON response from {action_desc} (HTTP status {status_code_str}).",
                raw_response_text=resp_text), False
        logger.error("Unexpected Python error during %s: %s", action_desc, safe(e), exc_info=exc_info)
        return APIError(f"Unexpected Python error processing API call for {action_desc}: {safe(e)}"), False

    def _post_request_for_outcome(
        self,
        endpoint: str,
        payload_dict: Dict[str, Any],
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str], bool, bool, Optional[str]]:
        """Outcome-oriented single-attempt POST. Never retries. Non-2xx is not REJECTED.

        Returns:
            (response_dict, transport_classification, request_sent, response_received, error_message)

        Only HTTP 2xx with a parsed JSON object yields transport_classification=None so that
        ACCEPTED/REJECTED application tables may run. Any other status or transport fault
        yields OUTCOME_UNKNOWN via a non-None transport_classification.
        """
        self._ensure_valid_token()

        request_url = f"{self.base_url}{endpoint}"
        effective_timeout = (self.connect_timeout, self.read_timeout)
        request_sent = False
        windows = self._disclosure_windows()   # error_message text passes the disclosure guard

        try:
            # Exactly one outbound attempt — no 401 re-auth replay, no loops.
            response = self.session.post(
                request_url, json=payload_dict, timeout=effective_timeout
            )
            request_sent = True
            status = int(response.status_code)

            body = None  # type: Optional[Dict[str, Any]]
            err_msg = None  # type: Optional[str]
            try:
                parsed = response.json()
                if isinstance(parsed, dict):
                    body = parsed
                    err_msg = parsed.get("errorMessage")
                    if err_msg is not None:
                        err_msg = withhold(err_msg, windows)
            except (json.JSONDecodeError, ValueError, TypeError):
                body = None

            if status < 200 or status >= 300:
                # Preserve body for diagnostics but NEVER allow ACCEPTED/REJECTED tables.
                return (
                    body,
                    "http_%s" % status,
                    True,
                    True,
                    err_msg or ("HTTP %s" % status),
                )

            if body is None:
                return (
                    None,
                    "unparseable",
                    True,
                    True,
                    "response was not a JSON object",
                )
            return (body, None, True, True, None)
        except requests.exceptions.Timeout as exc:
            caught, kind, sent = exc, "timeout", True
        except requests.exceptions.ConnectionError as exc:
            caught, kind, sent = exc, "connection_error", request_sent
        except requests.exceptions.RequestException as exc:
            caught, kind, sent = exc, "connection_error", request_sent
        except Exception as exc:  # pylint: disable=broad-except
            caught, kind, sent = exc, "transport_error", request_sent
        # handlers above only bind; the error text is built here, through the disclosure guard
        return (None, kind, sent, False, withhold(caught, windows))

    @staticmethod
    def _map_place_order_outcome(
        raw: Optional[Dict[str, Any]],
        transport_classification: Optional[str],
        request_sent: bool,
        response_received: bool,
        error_message: Optional[str],
    ) -> schemas.OrderPlacementOutcome:
        if transport_classification or not response_received:
            return schemas.OrderPlacementOutcome(
                state=schemas.OutcomeState.OUTCOME_UNKNOWN,
                request_sent=request_sent,
                response_received=response_received,
                transport_classification=transport_classification,
                parse_ok=False,
                error_message=error_message,
            )

        try:
            parsed = schemas.PlaceOrderResponse.model_validate(raw)
        except ValidationError:
            return schemas.OrderPlacementOutcome(
                state=schemas.OutcomeState.OUTCOME_UNKNOWN,
                request_sent=True,
                response_received=True,
                parse_ok=False,
                error_message="failed to parse PlaceOrderResponse",
            )

        valid_order_id = (
            parsed.order_id is not None
            and isinstance(parsed.order_id, int)
            and parsed.order_id > 0
        )

        if (
            parsed.success is True
            and parsed.error_code == schemas.PlaceOrderErrorCode.Success
            and valid_order_id
        ):
            return schemas.OrderPlacementOutcome(
                state=schemas.OutcomeState.ACCEPTED,
                request_sent=True,
                response_received=True,
                order_id=parsed.order_id,
                error_code=int(parsed.error_code),
                error_message=parsed.error_message,
                parse_ok=True,
            )

        if parsed.success is False and parsed.error_code in schemas.PLACE_REJECT_CODES:
            return schemas.OrderPlacementOutcome(
                state=schemas.OutcomeState.REJECTED,
                request_sent=True,
                response_received=True,
                error_code=int(parsed.error_code),
                error_message=parsed.error_message,
                parse_ok=True,
            )

        return schemas.OrderPlacementOutcome(
            state=schemas.OutcomeState.OUTCOME_UNKNOWN,
            request_sent=True,
            response_received=True,
            order_id=parsed.order_id if valid_order_id else None,
            error_code=int(parsed.error_code),
            error_message=parsed.error_message,
            parse_ok=True,
        )

    @staticmethod
    def _map_modify_order_outcome(
        raw: Optional[Dict[str, Any]],
        transport_classification: Optional[str],
        request_sent: bool,
        response_received: bool,
        error_message: Optional[str],
        account_id: int,
        order_id: int,
    ) -> schemas.OrderModifyOutcome:
        if transport_classification or not response_received:
            return schemas.OrderModifyOutcome(
                state=schemas.OutcomeState.OUTCOME_UNKNOWN,
                request_sent=request_sent,
                response_received=response_received,
                account_id=account_id,
                order_id=order_id,
                transport_classification=transport_classification,
                parse_ok=False,
                error_message=error_message,
            )

        try:
            parsed = schemas.ModifyOrderResponseTyped.model_validate(raw)
        except ValidationError:
            return schemas.OrderModifyOutcome(
                state=schemas.OutcomeState.OUTCOME_UNKNOWN,
                request_sent=True,
                response_received=True,
                account_id=account_id,
                order_id=order_id,
                parse_ok=False,
                error_message="failed to parse ModifyOrderResponse",
            )

        if parsed.success is True and parsed.error_code == schemas.ModifyOrderErrorCode.Success:
            return schemas.OrderModifyOutcome(
                state=schemas.OutcomeState.ACCEPTED,
                request_sent=True,
                response_received=True,
                account_id=account_id,
                order_id=order_id,
                error_code=int(parsed.error_code),
                error_message=parsed.error_message,
                parse_ok=True,
            )

        if parsed.success is False and parsed.error_code in schemas.MODIFY_REJECT_CODES:
            return schemas.OrderModifyOutcome(
                state=schemas.OutcomeState.REJECTED,
                request_sent=True,
                response_received=True,
                account_id=account_id,
                order_id=order_id,
                error_code=int(parsed.error_code),
                error_message=parsed.error_message,
                parse_ok=True,
            )

        return schemas.OrderModifyOutcome(
            state=schemas.OutcomeState.OUTCOME_UNKNOWN,
            request_sent=True,
            response_received=True,
            account_id=account_id,
            order_id=order_id,
            error_code=int(parsed.error_code),
            error_message=parsed.error_message,
            parse_ok=True,
        )

    # --- Public API Methods (Example: get_historical_bars with corrected timeout usage) ---

    def get_historical_bars(self, 
                            contract_id: Union[str, int], 
                            start_time_iso: str, 
                            end_time_iso: str,
                            unit: int, 
                            unit_number: int, 
                            limit: int,
                            account_id: Optional[int] = None, # <--- ADDED account_id parameter
                            include_partial_bar: bool = False, 
                            live: bool = False
                           ) -> schemas.HistoricalBarsResponse: 
        """Fetches historical bars, returning a Pydantic HistoricalBarsResponse model."""
        response_dict_hist_bars: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.HistoricalBarsRequest(
                accountId=account_id, # <--- PASS account_id
                contractId=contract_id, 
                startTime=start_time_iso, 
                endTime=end_time_iso,
                unit=unit, 
                unitNumber=unit_number, 
                limit=min(limit, MAX_BARS_PER_REQUEST),
                includePartialBar=include_partial_bar, 
                live=live
            )
            # Use model_dump with exclude_none=True to omit accountId if it's None
            payload_dict = request_model.model_dump(by_alias=True, exclude_none=True) 
            
            history_read_timeout = 45.0 # seconds
            response_dict_hist_bars = self._post_request(
                "/api/History/retrieveBars", 
                payload_dict,
                per_request_timeout_override=(self.connect_timeout, history_read_timeout)
            )
            
            response_model = schemas.HistoricalBarsResponse.model_validate(response_dict_hist_bars)
            if response_model.bars: 
                response_model.bars.reverse() 
            return response_model
        except ValidationError as e_val: 
            raw_text_for_error = str(response_dict_hist_bars) if response_dict_hist_bars else "Response dictionary not available"
            raise APIResponseParsingError(f"Failed to parse HistoricalBarsResponse: {e_val}", raw_response_text=raw_text_for_error) from e_val
        except APIError: 
            raise
        except Exception as e_generic: 
            logger.error(f"Unexpected error in get_historical_bars: {e_generic}", exc_info=True)
            raise APIError(f"Unexpected error in get_historical_bars: {e_generic}") from e_generic
        
    # Ensure all other public methods (get_accounts, search_contracts, place_order, etc.)
    # also have `except ValidationError as e_val:` where they call `model_validate`
    # and pass `raw_response_text` to APIResponseParsingError correctly.

    # Placeholder for other methods from the original file to maintain line count:
    def get_accounts(self, only_active: bool = True) -> List[schemas.Account]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            # ... (request model creation and _post_request call) ...
            request_model = schemas.AccountSearchRequest(onlyActiveAccounts=only_active)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Account/search", payload_dict)
            response_model = schemas.AccountSearchResponse.model_validate(response_dict)
            return response_model.accounts
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse AccountSearchResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err get_accounts: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_contracts_raw(self, search_text: str, live: bool = False) -> Dict[str, Any]:
        """Return raw /api/Contract/search JSON before model normalization."""
        response_dict: Optional[Dict[str, Any]] = None
        try:
            request_model = schemas.ContractSearchRequest(searchText=search_text, live=live)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Contract/search", payload_dict)
            if not isinstance(response_dict, dict):
                raise APIResponseParsingError(
                    "Failed to parse raw ContractSearchResponse: response was not a JSON object",
                    raw_response_text=str(response_dict),
                )
            return response_dict
        except APIError:
            raise
        except Exception as e_generic:
            logger.error(f"Err search_contracts_raw: {e_generic}")
            raise APIError(f"Err: {e_generic}")

    def search_contracts(self, search_text: str, live: bool = False) -> List[schemas.Contract]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.ContractSearchRequest(searchText=search_text, live=live)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Contract/search", payload_dict)
            response_model = schemas.ContractSearchResponse.model_validate(response_dict)
            return response_model.contracts
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse ContractSearchResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err search_contracts: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_contract_by_id(self, contract_id: str) -> List[schemas.Contract]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.ContractSearchByIdRequest(contractId=contract_id)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Contract/searchById", payload_dict)
            response_model = schemas.ContractSearchResponse.model_validate(response_dict)
            return response_model.contracts
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse ContractSearchResponse (by ID): {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err search_contract_by_id: {e_generic}"); raise APIError(f"Err: {e_generic}")
    
    def place_order(
        self,
        order_payload_model: Union[
            schemas.OrderBase,
            schemas.PlaceOrderRequest,
            schemas.NativeBracketMarketRequest,
            schemas.NativeBracketLimitRequest,
        ],
    ) -> Union[schemas.OrderPlacementResponse, schemas.PlaceOrderResponse]:
        if isinstance(
            order_payload_model,
            (
                schemas.PlaceOrderRequest,
                schemas.NativeBracketMarketRequest,
                schemas.NativeBracketLimitRequest,
            ),
        ):
            response_dict: Optional[Dict[str, Any]] = None
            try:
                payload_dict = order_payload_model.model_dump(by_alias=True, exclude_none=True)
                response_dict = self._post_request(
                    "/api/Order/place", payload_dict, allow_retry=False
                )
                return schemas.PlaceOrderResponse.model_validate(response_dict)
            except ValidationError as e_val:
                raise APIResponseParsingError(
                    "Failed to parse PlaceOrderResponse: %s" % e_val,
                    raw_response_text=str(response_dict),
                ) from e_val
            except APIError:
                raise
            except Exception as e_generic:
                logger.error("Err place_order (typed): %s", e_generic)
                raise APIError("Err: %s" % e_generic) from e_generic

        if not isinstance(order_payload_model, schemas.OrderBase):
            raise TypeError("place_order expects a Pydantic OrderBase derived model instance.")
        response_dict = None  # type: Optional[Dict[str, Any]]
        try:
            payload_dict = order_payload_model.model_dump(by_alias=True, exclude_none=True)
            # ProjectX Order/place expects "type"; never substitute a safer-looking default.
            order_type_code = payload_dict.get("type")
            if order_type_code is None and "orderType" in payload_dict:
                order_type_code = payload_dict["orderType"]
            if type(order_type_code) is not int:
                raise InvalidParameterError("Order payload requires integer field 'type'.")
            if order_type_code not in {1, 2, 4, 5, 6, 7}:
                raise InvalidParameterError(
                    "Unsupported ProjectX Order/place type: %s." % order_type_code
                )
            payload_dict["type"] = order_type_code
            payload_dict.pop("orderType", None)
            response_dict = self._post_request(
                "/api/Order/place", payload_dict, allow_retry=False
            )
            return schemas.OrderPlacementResponse.model_validate(response_dict)
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse OrderPlacementResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err place_order: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def place_order_with_outcome(
        self,
        request: Union[
            schemas.PlaceOrderRequest,
            schemas.NativeBracketMarketRequest,
            schemas.NativeBracketLimitRequest,
        ],
    ) -> schemas.OrderPlacementOutcome:
        allowed = (
            schemas.PlaceOrderRequest,
            schemas.NativeBracketMarketRequest,
            schemas.NativeBracketLimitRequest,
        )
        if not isinstance(request, allowed):
            raise TypeError(
                "place_order_with_outcome expects PlaceOrderRequest or NativeBracket request models."
            )
        payload_dict = request.model_dump(by_alias=True, exclude_none=True)
        raw, transport, sent, received, err = self._post_request_for_outcome(
            "/api/Order/place", payload_dict
        )
        return self._map_place_order_outcome(raw, transport, sent, received, err)

    def query_orders_v2(
        self, request: schemas.SearchOrdersQueryRequest
    ) -> schemas.SearchOrdersQueryResponse:
        response_dict: Optional[Dict[str, Any]] = None
        try:
            payload_dict = request.model_dump(
                mode="json", by_alias=True, exclude_none=True
            )
            response_dict = self._post_request("/api/Order/v2/query", payload_dict)
            return schemas.SearchOrdersQueryResponse.model_validate(response_dict)
        except ValidationError as e_val:
            raise APIResponseParsingError(
                "Failed to parse SearchOrdersQueryResponse: %s" % e_val,
                raw_response_text=str(response_dict),
            ) from e_val
        except APIError:
            raise
        except Exception as e_generic:
            logger.error("Err query_orders_v2: %s", e_generic)
            raise APIError("Err: %s" % e_generic) from e_generic

    def query_orders_v2_paginated(
        self,
        account_id: int,
        statuses: List[schemas.OrderStatus],
        page_size: int,
        max_pages: int,
    ) -> schemas.PaginationTraversalResult:
        if page_size <= 0:
            raise InvalidParameterError("page_size must be > 0")
        if max_pages <= 0:
            raise InvalidParameterError("max_pages must be > 0")
        if not statuses:
            raise InvalidParameterError("statuses must be non-empty")

        accumulated = []  # type: List[schemas.OrderModel]
        seen_ids = set()  # type: set
        total_count = None  # type: Optional[int]
        page_offset = 0
        page_index = 0

        def _unknown(reason: str) -> schemas.PaginationTraversalResult:
            return schemas.PaginationTraversalResult(
                state=schemas.PaginationResultState.UNKNOWN,
                orders=tuple(accumulated),
                total_count=total_count,
                pages_consumed=page_index,
                reason=reason,
            )

        while True:
            if page_index >= max_pages:
                return _unknown("max_pages reached before completeness")

            request = schemas.SearchOrdersQueryRequest(
                filter=schemas.GatewayOrderFilter(
                    accountId=account_id,
                    statuses=statuses,
                ),
                pageSize=page_size,
                pageOffset=page_offset,
                sortBy=schemas.OrderSortField.Id,
                sortDirection=schemas.SortDirection.Asc,
                includeTotalCount=True,
            )
            try:
                response = self.query_orders_v2(request)
            except (APIError, ValidationError) as exc:
                return _unknown("query failure: %s" % exc)

            if response.success is not True:
                return _unknown("success is not True")
            if response.error_code != schemas.SearchOrderErrorCode.Success:
                return _unknown("errorCode is not Success")
            if response.total_count is None:
                return _unknown("totalCount absent")
            if response.total_count < 0:
                return _unknown("totalCount < 0")
            if total_count is None:
                total_count = response.total_count
            elif response.total_count != total_count:
                return _unknown("totalCount changed across pages")

            if response.orders is None:
                return _unknown("orders is None")

            orders_page = response.orders
            if len(orders_page) > page_size:
                return _unknown("returned len(orders) > page_size")

            for order in orders_page:
                if not isinstance(order.id, int) or order.id <= 0:
                    return _unknown("order id absent, non-integer, or <= 0")
                if order.id in seen_ids:
                    return _unknown("duplicate order ID observed")
                seen_ids.add(order.id)
                accumulated.append(order)

            if total_count < len(seen_ids):
                return _unknown("totalCount < accumulated unique count")

            page_index += 1

            if len(orders_page) == 0 and len(seen_ids) < total_count:
                return _unknown("zero-length page before unique_count == totalCount")

            if len(seen_ids) == total_count:
                return schemas.PaginationTraversalResult(
                    state=schemas.PaginationResultState.COMPLETE,
                    orders=tuple(accumulated),
                    total_count=total_count,
                    pages_consumed=page_index,
                )

            if len(orders_page) == 0:
                return _unknown("zero-length page with incomplete accumulation")

            next_offset = page_offset + len(orders_page)
            if next_offset == page_offset and len(orders_page) > 0:
                return _unknown("offset failed to advance")
            page_offset = next_offset

    def modify_bracket_stop(
        self, request: schemas.ModifyBracketStopRequest
    ) -> schemas.OrderModifyOutcome:
        payload_dict = request.model_dump(by_alias=True, exclude_none=True)
        raw, transport, sent, received, err = self._post_request_for_outcome(
            "/api/Order/modify", payload_dict
        )
        return self._map_modify_order_outcome(
            raw,
            transport,
            sent,
            received,
            err,
            request.account_id,
            request.order_id,
        )

    def cancel_order(self, account_id: int, order_id: int) -> schemas.CancelOrderResponse:
        """Returns endpoint acknowledgement, NOT broker-state confirmation.

        Do NOT use as cancellation proof for certification or write-path safety.
        Use cancel_order_with_confirmation().
        """
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.CancelOrderRequest(accountId=account_id, orderId=order_id)
            payload_dict = request_model.model_dump(by_alias=True)
            # Legacy method: endpoint acknowledgement only, not broker-state confirmation.
            response_dict = self._post_request("/api/Order/cancel", payload_dict)
            return schemas.CancelOrderResponse.model_validate(response_dict)
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse CancelOrderResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err cancel_order: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_open_orders_raw(self, account_id: int) -> Dict[str, Any]:
        """Return raw /api/Order/searchOpen JSON before model normalization."""
        response_dict: Optional[Dict[str, Any]] = None
        try:
            request_model = schemas.SearchOpenOrdersRequest(accountId=account_id)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Order/searchOpen", payload_dict)
            if not isinstance(response_dict, dict):
                raise APIResponseParsingError(
                    "Failed to parse raw SearchOpenOrdersResponse: response was not a JSON object",
                    raw_response_text=str(response_dict),
                )
            return response_dict
        except APIError:
            raise
        except Exception as e_generic:
            logger.error(f"Err search_open_orders_raw: {e_generic}")
            raise APIError(f"Err: {e_generic}")

    def search_open_orders(self, account_id: int) -> List[schemas.OrderDetails]:
        response_dict: Optional[Dict[str, Any]] = None
        try:
            response_dict = self.search_open_orders_raw(account_id)
            response_model = schemas.SearchOpenOrdersResponse.model_validate(response_dict)
            return response_model.orders
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse SearchOpenOrdersResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError:
            raise
        except Exception as e_generic:
            logger.error(f"Err search_open_orders: {e_generic}")
            raise APIError(f"Err: {e_generic}")

    def cancel_order_with_confirmation(
        self,
        account_id: int,
        order_id: int,
        search_start_timestamp_iso: str,
        search_end_timestamp_iso: Optional[str] = None,
    ) -> schemas.CancelResult:
        """Cancel an order and confirm broker state by REST read-back."""
        cancel_response: Optional[schemas.CancelOrderResponse] = None
        try:
            cancel_response = self.cancel_order(account_id=account_id, order_id=order_id)
        except (APITimeoutError, APIResponseParsingError) as exc:
            return self._cancel_result(
                schemas.CancelState.UNCONFIRMED,
                account_id,
                order_id,
                "cancel request may have reached broker, but response was not confirmed",
                error=str(exc),
            )
        except InvalidParameterError as exc:
            return self._cancel_result(
                schemas.CancelState.FAILED,
                account_id,
                order_id,
                "cancel request rejected before broker-state confirmation",
                error=str(exc),
            )
        except APIError as exc:
            return self._cancel_result(
                schemas.CancelState.FAILED,
                account_id,
                order_id,
                "cancel endpoint rejected the request",
                error=str(exc),
            )

        try:
            open_orders = self.search_open_orders(account_id=account_id)
            open_match = self._find_order(open_orders, order_id)
            if open_match is not None:
                status = getattr(open_match, "status", None)
                if status == PROJECTX_STATUS_FILLED:
                    return self._cancel_result(
                        schemas.CancelState.RACE_LOST_FILLED,
                        account_id,
                        order_id,
                        "read-back shows order filled before cancellation was confirmed",
                        cancel_response=cancel_response,
                        readback_source="searchOpen",
                        readback_order_status=status,
                    )
                return self._cancel_result(
                    schemas.CancelState.FAILED,
                    account_id,
                    order_id,
                    "read-back shows order still open/live after cancel acknowledgement",
                    cancel_response=cancel_response,
                    readback_source="searchOpen",
                    readback_order_status=status,
                )

            searched_orders = self.search_orders(
                account_id=account_id,
                start_timestamp_iso=search_start_timestamp_iso,
                end_timestamp_iso=search_end_timestamp_iso,
            )
            searched_match = self._find_order(searched_orders, order_id)
            if searched_match is None:
                return self._cancel_result(
                    schemas.CancelState.CONFIRMED,
                    account_id,
                    order_id,
                    "order absent from searchOpen and bounded order search",
                    cancel_response=cancel_response,
                    readback_source="searchOpen+search",
                )

            status = getattr(searched_match, "status", None)
            if status == PROJECTX_STATUS_FILLED:
                return self._cancel_result(
                    schemas.CancelState.RACE_LOST_FILLED,
                    account_id,
                    order_id,
                    "read-back shows order filled before cancellation was confirmed",
                    cancel_response=cancel_response,
                    readback_source="search",
                    readback_order_status=status,
                )
            if status in PROJECTX_CONFIRMED_TERMINAL_STATUSES:
                return self._cancel_result(
                    schemas.CancelState.CONFIRMED,
                    account_id,
                    order_id,
                    "read-back shows terminal non-filled order status",
                    cancel_response=cancel_response,
                    readback_source="search",
                    readback_order_status=status,
                )
            if status in PROJECTX_LIVE_ORDER_STATUSES:
                return self._cancel_result(
                    schemas.CancelState.FAILED,
                    account_id,
                    order_id,
                    "read-back shows order still live after cancel acknowledgement",
                    cancel_response=cancel_response,
                    readback_source="search",
                    readback_order_status=status,
                )
            return self._cancel_result(
                schemas.CancelState.UNCONFIRMED,
                account_id,
                order_id,
                "read-back returned an ambiguous order status",
                cancel_response=cancel_response,
                readback_source="search",
                readback_order_status=status,
            )
        except (APITimeoutError, APIResponseParsingError, APIError) as exc:
            return self._cancel_result(
                schemas.CancelState.UNCONFIRMED,
                account_id,
                order_id,
                "cancel acknowledged, but read-back confirmation failed",
                cancel_response=cancel_response,
                error=str(exc),
            )

    @staticmethod
    def _find_order(orders: List[schemas.OrderDetails], order_id: int) -> Optional[schemas.OrderDetails]:
        for order in orders:
            if getattr(order, "id", None) == order_id:
                return order
        return None

    @staticmethod
    def _cancel_result(
        state: schemas.CancelState,
        account_id: int,
        order_id: int,
        reason: str,
        cancel_response: Optional[schemas.CancelOrderResponse] = None,
        readback_source: Optional[str] = None,
        readback_order_status: Optional[int] = None,
        error: Optional[str] = None,
    ) -> schemas.CancelResult:
        return schemas.CancelResult(
            state=state,
            account_id=account_id,
            order_id=order_id,
            cancel_response=cancel_response,
            readback_source=readback_source,
            readback_order_status=readback_order_status,
            reason=reason,
            error=error,
        )

    def modify_order(self, modification_request_model: schemas.ModifyOrderRequest) -> schemas.ModifyOrderResponse:
        if not isinstance(modification_request_model, schemas.ModifyOrderRequest):
             raise TypeError("modify_order expects a Pydantic ModifyOrderRequest model instance.")
        response_dict: Optional[Dict[str,Any]] = None
        try:
            payload_dict = modification_request_model.model_dump(by_alias=True, exclude_none=True)
            response_dict = self._post_request("/api/Order/modify", payload_dict)
            return schemas.ModifyOrderResponse.model_validate(response_dict)
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse ModifyOrderResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err modify_order: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_orders(self, account_id: int, start_timestamp_iso: str,
                      end_timestamp_iso: Optional[str] = None) -> List[schemas.OrderDetails]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.OrderSearchRequest(
                accountId=account_id, startTimestamp=start_timestamp_iso, endTimestamp=end_timestamp_iso
            )
            payload_dict = request_model.model_dump(by_alias=True, exclude_none=True)
            response_dict = self._post_request("/api/Order/search", payload_dict)
            response_model = schemas.OrderSearchResponse.model_validate(response_dict)
            return response_model.orders
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse OrderSearchResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err search_orders: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def close_contract_position(self, account_id: int, contract_id: str) -> schemas.PositionManagementResponse:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.CloseContractPositionRequest(accountId=account_id, contractId=contract_id)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Position/closeContract", payload_dict)
            return schemas.PositionManagementResponse.model_validate(response_dict)
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse PositionManagementResponse (close): {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err close_contract_position: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def partial_close_contract_position(self, account_id: int, contract_id: str,
                                        size: int) -> schemas.PositionManagementResponse:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.PartialCloseContractPositionRequest(
                accountId=account_id, contractId=contract_id, size=size
            )
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Position/partialCloseContract", payload_dict)
            return schemas.PositionManagementResponse.model_validate(response_dict)
        except ValidationError as e_val: 
            if "size" in str(e_val).lower(): 
                raise InvalidParameterError(f"Invalid size for partial close: {size}. Details: {e_val}") from e_val
            raise APIResponseParsingError(f"Failed to parse PositionManagementResponse (partial close): {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err partial_close_contract_position: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_open_positions(self, account_id: int) -> List[schemas.Position]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.SearchOpenPositionsRequest(accountId=account_id)
            payload_dict = request_model.model_dump(by_alias=True)
            response_dict = self._post_request("/api/Position/searchOpen", payload_dict)
            response_model = schemas.SearchOpenPositionsResponse.model_validate(response_dict)
            return response_model.positions
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse SearchOpenPositionsResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err search_open_positions: {e_generic}"); raise APIError(f"Err: {e_generic}")

    def search_trades(self, account_id: int, start_timestamp_iso: str,
                      end_timestamp_iso: Optional[str] = None) -> List[schemas.Trade]:
        response_dict: Optional[Dict[str,Any]] = None
        try:
            request_model = schemas.TradeSearchRequest(
                accountId=account_id, startTimestamp=start_timestamp_iso, endTimestamp=end_timestamp_iso
            )
            payload_dict = request_model.model_dump(by_alias=True, exclude_none=True)
            response_dict = self._post_request("/api/Trade/search", payload_dict)
            response_model = schemas.TradeSearchResponse.model_validate(response_dict)
            return response_model.trades
        except ValidationError as e_val:
            raise APIResponseParsingError(f"Failed to parse TradeSearchResponse: {e_val}", raw_response_text=str(response_dict)) from e_val
        except APIError: raise
        except Exception as e_generic: logger.error(f"Err search_trades: {e_generic}"); raise APIError(f"Err: {e_generic}")

    # REMOVED: Old get_candles and _make_request methods as they were causing 404s
    # and are superseded by the Pydantic-based get_historical_bars and _post_request.
    # REMOVED: Old _ensure_authenticated as APIClient is initialized with a token.

    @staticmethod
    def initial_authenticate_app(username: str, password: str, app_id: str, verify_key: str,
                                 api_url: Optional[str] = None) -> schemas.AuthResponse:
        """Authenticates as an authorized application, returning a Pydantic AuthResponse model.

        api_url: REFUSED when not None (C-3); the base URL comes from the configured Settings.
        The request carries a password and a verify key, so it goes through tsxapipy.api.credential_http: failures
        raise AuthenticationError with no credential material, exception text or response content, chained to
        nothing."""
        settings = get_settings()
        refuse_overrides(api_url=api_url)
        action_desc = "Static Initial App Authentication"
        payload_dict = build_payload(action_desc, schemas.AuthLoginAppRequest,
                                     userName=username, password=password, appId=app_id, verifyKey=verify_key)
        request_url = f"{settings.api_url}/api/Auth/loginApp"
        logger.debug("%s: URL='%s'", action_desc, request_url)
        # A direct POST, not self.session: this is a static method, possibly called before an APIClient exists.
        data = post_credential_request(action_desc, request_url, payload_dict, timeout=15)
        auth_response_model = parse_auth_response(action_desc, data)
        logger.info("%s successful.", action_desc)
        return auth_response_model
