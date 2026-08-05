from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pytest
from pydantic import ValidationError

from tsxapipy.api.client import APIClient
from tsxapipy.api import schemas
from tsxapipy.trading.order_handler import OrderPlacer


def _client():
    return APIClient(
        initial_token="unit-test-token",
        token_acquired_at=datetime.now(timezone.utc),
        api_base_url="https://unit.test",
    )


def _bracket_kwargs(**overrides):
    base = {
        "accountId": 1,
        "contractId": "CON.F.US.MNQ.M26",
        "side": schemas.OrderSide.Bid,
        "size": 1,
        "customTag": "mm-bracket-1",
        "stopLossBracket": {"ticks": 4, "type": schemas.OrderType.Stop},
        "takeProfitBracket": {"ticks": 8, "type": schemas.OrderType.Limit},
    }
    base.update(overrides)
    return base


def test_size_zero_rejected_pre_send():
    with pytest.raises(ValidationError):
        schemas.NativeBracketMarketRequest(**_bracket_kwargs(size=0))


def test_size_negative_rejected_pre_send():
    with pytest.raises(ValidationError):
        schemas.NativeBracketMarketRequest(**_bracket_kwargs(size=-1))


def test_empty_custom_tag_rejected_pre_send():
    with pytest.raises(ValidationError):
        schemas.NativeBracketMarketRequest(**_bracket_kwargs(customTag=""))


def test_valid_native_bracket_accepted():
    req = schemas.NativeBracketMarketRequest(**_bracket_kwargs())
    assert req.size == 1
    assert req.custom_tag == "mm-bracket-1"


def test_place_order_serializes_native_bracket_without_legacy_type_coercion():
    client = _client()
    client._ensure_valid_token = Mock()
    resp = Mock()
    resp.status_code = 200
    resp.json.return_value = {
        "success": True,
        "errorCode": 0,
        "orderId": 42,
        "errorMessage": None,
    }
    client.session.post = Mock(return_value=resp)
    req = schemas.NativeBracketMarketRequest(**_bracket_kwargs())
    out = client.place_order(req)
    assert isinstance(out, schemas.PlaceOrderResponse)
    assert out.order_id == 42
    assert client.session.post.call_count == 1
    args, kwargs = client.session.post.call_args
    assert args[0].endswith("/api/Order/place")
    payload = kwargs["json"]
    assert payload["customTag"] == "mm-bracket-1"
    assert "stopLossBracket" in payload


def test_order_placer_uses_outcome_path_not_post_request():
    client = _client()
    client._post_request = Mock(side_effect=AssertionError("_post_request must not be called"))
    client.place_order_with_outcome = Mock(
        return_value=schemas.OrderPlacementOutcome(
            state=schemas.OutcomeState.ACCEPTED,
            request_sent=True,
            response_received=True,
            order_id=99,
            error_code=0,
            parse_ok=True,
        )
    )
    placer = OrderPlacer(client, account_id=1)
    req = schemas.NativeBracketMarketRequest(**_bracket_kwargs())
    outcome = placer.place_native_bracket_order(req)
    assert outcome.state == schemas.OutcomeState.ACCEPTED
    assert outcome.order_id == 99
    client.place_order_with_outcome.assert_called_once_with(req)


def test_pre_send_validation_not_broker_rejected():
    client = _client()
    client.session.post = Mock(side_effect=AssertionError("must not send"))
    with pytest.raises(ValidationError):
        schemas.NativeBracketLimitRequest(
            **_bracket_kwargs(size=0, limitPrice=100.0, type=schemas.OrderType.Limit)
        )
    assert client.session.post.call_count == 0
