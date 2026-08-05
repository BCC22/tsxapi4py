from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
import requests

from tsxapipy.api.client import APIClient
from tsxapipy.api import schemas
from tsxapipy.api.exceptions import APIHttpError, APITimeoutError


def _client():
    client = APIClient(
        initial_token="unit-test-token",
        token_acquired_at=datetime.now(timezone.utc),
        api_base_url="https://unit.test",
    )
    client._ensure_valid_token = Mock()
    return client


def _bracket_request():
    return schemas.NativeBracketMarketRequest(
        accountId=1,
        contractId="CON.F.US.MNQ.M26",
        side=schemas.OrderSide.Bid,
        size=1,
        customTag="tag-1",
        stopLossBracket=schemas.PlaceOrderBracket(ticks=4, type=schemas.OrderType.Stop),
        takeProfitBracket=schemas.PlaceOrderBracket(ticks=8, type=schemas.OrderType.Limit),
    )


def _fake_response(status_code, payload=None, text="", raise_json=False):
    resp = Mock()
    resp.status_code = status_code
    resp.text = text if text else ("" if payload is None else str(payload))
    resp.headers = {}
    if raise_json:
        resp.json.side_effect = requests.exceptions.JSONDecodeError("err", "doc", 0)
    elif payload is None and status_code >= 300:
        resp.json.side_effect = ValueError("no json")
    else:
        resp.json.return_value = payload
    if status_code >= 400:
        err = requests.exceptions.HTTPError(
            "HTTP %s" % status_code, response=resp
        )
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status = Mock()
    return resp


@pytest.mark.parametrize(
    "wire,expected_state,order_id",
    [
        ({"success": True, "errorCode": 0, "orderId": 100}, schemas.OutcomeState.ACCEPTED, 100),
        (
            {"success": False, "errorCode": 2, "errorMessage": "rejected"},
            schemas.OutcomeState.REJECTED,
            None,
        ),
        (
            {"success": False, "errorCode": 6, "errorMessage": "pending"},
            schemas.OutcomeState.OUTCOME_UNKNOWN,
            None,
        ),
        (
            {"success": False, "errorCode": 7, "errorMessage": "unknown"},
            schemas.OutcomeState.OUTCOME_UNKNOWN,
            None,
        ),
        (
            {"success": True, "errorCode": 0, "orderId": 0},
            schemas.OutcomeState.OUTCOME_UNKNOWN,
            None,
        ),
        (
            {"success": False, "errorCode": 0},
            schemas.OutcomeState.OUTCOME_UNKNOWN,
            None,
        ),
    ],
)
def test_place_order_with_outcome_mapping_via_session(wire, expected_state, order_id):
    client = _client()
    client.session.post = Mock(return_value=_fake_response(200, wire))
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == expected_state
    assert outcome.request_sent is True
    assert outcome.response_received is True
    assert client.session.post.call_count == 1
    args, kwargs = client.session.post.call_args
    assert args[0].endswith("/api/Order/place")
    assert "stopLossBracket" in kwargs["json"]
    if expected_state == schemas.OutcomeState.ACCEPTED:
        assert outcome.order_id == order_id
        assert outcome.parse_ok is True


@pytest.mark.parametrize("status", [400, 401, 409, 422, 500])
def test_non_2xx_json_rejection_body_is_unknown_not_rejected(status):
    client = _client()
    body = {"success": False, "errorCode": 2, "errorMessage": "looks rejected"}
    client.session.post = Mock(return_value=_fake_response(status, body))
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.request_sent is True
    assert outcome.response_received is True
    assert outcome.transport_classification == "http_%s" % status
    assert client.session.post.call_count == 1


def test_place_timeout_is_unknown_single_attempt():
    client = _client()
    client.session.post = Mock(side_effect=requests.exceptions.Timeout("timed out"))
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.transport_classification == "timeout"
    assert outcome.request_sent is True
    assert outcome.response_received is False
    assert client.session.post.call_count == 1


def test_place_connection_error_single_attempt():
    client = _client()
    client.session.post = Mock(
        side_effect=requests.exceptions.ConnectionError("conn reset")
    )
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.transport_classification == "connection_error"
    assert client.session.post.call_count == 1


def test_malformed_2xx_response_is_unknown_single_attempt():
    client = _client()
    client.session.post = Mock(return_value=_fake_response(200, raise_json=True))
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.transport_classification == "unparseable"
    assert client.session.post.call_count == 1


def test_modify_bracket_stop_accepted_via_session():
    client = _client()
    client.session.post = Mock(
        return_value=_fake_response(200, {"success": True, "errorCode": 0})
    )
    req = schemas.ModifyBracketStopRequest(accountId=1, orderId=10, stopPrice=99.5)
    outcome = client.modify_bracket_stop(req)
    assert outcome.state == schemas.OutcomeState.ACCEPTED
    assert client.session.post.call_count == 1
    args, kwargs = client.session.post.call_args
    assert args[0].endswith("/api/Order/modify")
    assert set(kwargs["json"].keys()) == {"accountId", "orderId", "stopPrice"}


@pytest.mark.parametrize(
    "wire,expected_state",
    [
        ({"success": False, "errorCode": 2}, schemas.OutcomeState.REJECTED),
        ({"success": False, "errorCode": 4}, schemas.OutcomeState.OUTCOME_UNKNOWN),
        ({"success": False, "errorCode": 5}, schemas.OutcomeState.OUTCOME_UNKNOWN),
    ],
)
def test_modify_bracket_stop_outcome_mapping_via_session(wire, expected_state):
    client = _client()
    client.session.post = Mock(return_value=_fake_response(200, wire))
    req = schemas.ModifyBracketStopRequest(accountId=1, orderId=10, stopPrice=99.5)
    outcome = client.modify_bracket_stop(req)
    assert outcome.state == expected_state
    assert client.session.post.call_count == 1


@pytest.mark.parametrize("status", [400, 401, 409, 422, 500])
def test_modify_non_2xx_never_rejected(status):
    client = _client()
    body = {"success": False, "errorCode": 2, "errorMessage": "rejected-looking"}
    client.session.post = Mock(return_value=_fake_response(status, body))
    req = schemas.ModifyBracketStopRequest(accountId=1, orderId=10, stopPrice=99.5)
    outcome = client.modify_bracket_stop(req)
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.transport_classification == "http_%s" % status
    assert client.session.post.call_count == 1


def test_place_order_typed_uses_single_session_post_no_retry_on_401():
    client = _client()
    client.session.post = Mock(
        return_value=_fake_response(401, {"success": False, "errorCode": 2})
    )
    req = _bracket_request()
    with pytest.raises(APIHttpError):
        client.place_order(req)
    assert client.session.post.call_count == 1


def test_place_order_timeout_raises_without_retry():
    client = _client()
    client.session.post = Mock(side_effect=requests.exceptions.Timeout("boom"))
    with pytest.raises((APITimeoutError, Exception)):
        client.place_order(_bracket_request())
    assert client.session.post.call_count == 1


def test_unparseable_place_response_is_unknown():
    client = _client()
    client.session.post = Mock(return_value=_fake_response(200, {"unexpected": True}))
    outcome = client.place_order_with_outcome(_bracket_request())
    assert outcome.state == schemas.OutcomeState.OUTCOME_UNKNOWN
    assert outcome.parse_ok is False
    assert client.session.post.call_count == 1
