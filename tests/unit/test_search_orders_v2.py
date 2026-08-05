from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from tsxapipy.api.client import APIClient
from tsxapipy.api import schemas


def _client():
    client = APIClient(
        initial_token="unit-test-token",
        token_acquired_at=datetime.now(timezone.utc),
        api_base_url="https://unit.test",
    )
    client._ensure_valid_token = Mock()
    return client


def _order_wire(order_id):
    now = "2026-01-01T00:00:00+00:00"
    return {
        "id": order_id,
        "accountId": 1,
        "contractId": "CON.F.US.MNQ.M26",
        "symbolId": "MNQ",
        "creationTimestamp": now,
        "updateTimestamp": now,
        "status": 1,
        "type": 1,
        "side": 0,
        "size": 1,
        "fillVolume": 0,
    }


def _page_response(orders, total_count, include_orders_key=True):
    body = {
        "success": True,
        "errorCode": 0,
        "totalCount": total_count,
    }
    if include_orders_key:
        body["orders"] = orders
    return body


def test_orders_key_absent_is_none_and_unknown_completeness():
    resp = schemas.SearchOrdersQueryResponse.model_validate(
        {"success": True, "errorCode": 0, "totalCount": 0}
    )
    assert resp.orders is None
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_orders_null_is_unknown_completeness():
    resp = schemas.SearchOrdersQueryResponse.model_validate(
        {"success": True, "errorCode": 0, "orders": None, "totalCount": 0}
    )
    assert resp.orders is None
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_explicit_empty_orders_static_complete_empty():
    resp = schemas.SearchOrdersQueryResponse.model_validate(
        {"success": True, "errorCode": 0, "orders": [], "totalCount": 0}
    )
    assert resp.orders == []
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.STATIC_COMPLETE_EMPTY
    )


def _one_order_model():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return schemas.OrderModel(
        id=1,
        accountId=1,
        contractId="CON.F.US.MNQ.M26",
        symbolId="MNQ",
        creationTimestamp=now,
        updateTimestamp=now,
        status=schemas.OrderStatus.Open,
        type=schemas.OrderType.Limit,
        side=schemas.OrderSide.Bid,
        size=1,
        fillVolume=0,
    )


def test_nonempty_orders_totalcount_match_is_unknown():
    resp = schemas.SearchOrdersQueryResponse(
        success=True,
        errorCode=schemas.SearchOrderErrorCode.Success,
        orders=[_one_order_model()],
        totalCount=1,
    )
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_nonempty_orders_totalcount_mismatch_is_unknown():
    resp = schemas.SearchOrdersQueryResponse(
        success=True,
        errorCode=schemas.SearchOrderErrorCode.Success,
        orders=[_one_order_model()],
        totalCount=100,
    )
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_empty_orders_nonzero_totalcount_is_unknown():
    resp = schemas.SearchOrdersQueryResponse(
        success=True,
        errorCode=schemas.SearchOrderErrorCode.Success,
        orders=[],
        totalCount=1,
    )
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_empty_orders_negative_totalcount_is_unknown():
    resp = schemas.SearchOrdersQueryResponse(
        success=True,
        errorCode=schemas.SearchOrderErrorCode.Success,
        orders=[],
        totalCount=-1,
    )
    assert (
        schemas.assess_search_orders_completeness(resp)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_static_complete_enum_removed_nonempty_cannot_certify():
    """Mutation-sensitive: STATIC_COMPLETE must not exist / not be returned."""
    assert not hasattr(schemas.CompletenessAssessment, "STATIC_COMPLETE")
    resp = schemas.SearchOrdersQueryResponse(
        success=True,
        errorCode=schemas.SearchOrderErrorCode.Success,
        orders=[_one_order_model()],
        totalCount=1,
    )
    assessment = schemas.assess_search_orders_completeness(resp)
    assert assessment == schemas.CompletenessAssessment.UNKNOWN
    assert assessment != "STATIC_COMPLETE"


def test_query_orders_v2_serializes_datetime_filters_as_json_strings():
    client = _client()
    resp_obj = Mock()
    resp_obj.status_code = 200
    resp_obj.raise_for_status = Mock()
    resp_obj.json = Mock(
        return_value={"success": True, "errorCode": 0, "orders": [], "totalCount": 0}
    )
    client.session.post = Mock(return_value=resp_obj)

    created_after = datetime(2026, 2, 1, 12, 0, 0, tzinfo=timezone.utc)
    created_before = datetime(2026, 2, 2, 12, 0, 0, tzinfo=timezone.utc)
    req = schemas.SearchOrdersQueryRequest(
        filter=schemas.GatewayOrderFilter(
            accountId=1,
            statuses=[schemas.OrderStatus.Open],
            createdAfter=created_after,
            createdBefore=created_before,
        ),
        pageSize=10,
        pageOffset=0,
        sortBy=schemas.OrderSortField.Id,
        sortDirection=schemas.SortDirection.Asc,
        includeTotalCount=True,
    )
    result = client.query_orders_v2(req)
    assert result.orders == []
    assert client.session.post.call_count == 1
    args, kwargs = client.session.post.call_args
    assert args[0].endswith("/api/Order/v2/query")
    payload = kwargs["json"]
    filt = payload["filter"]
    assert isinstance(filt["createdAfter"], str)
    assert isinstance(filt["createdBefore"], str)
    assert "T" in filt["createdAfter"]
    assert not isinstance(filt["createdAfter"], datetime)
    assert filt["accountId"] == 1
    assert filt["statuses"] == [int(schemas.OrderStatus.Open)]
    assert payload["sortBy"] == int(schemas.OrderSortField.Id)
    assert payload["sortDirection"] == int(schemas.SortDirection.Asc)
    assert payload["includeTotalCount"] is True


def test_gateway_filter_rejects_naive_datetime():
    with pytest.raises(Exception):
        schemas.GatewayOrderFilter(
            accountId=1,
            createdAfter=datetime(2026, 2, 1, 12, 0, 0),  # naive — forbidden
        )


def test_query_orders_v2_absent_orders_via_session():
    client = _client()
    client.session.post = Mock(
        return_value=Mock(
            status_code=200,
            json=Mock(return_value=_page_response(None, 0, include_orders_key=False)),
            raise_for_status=Mock(),
        )
    )
    # Use _post_request path: need raise_for_status no-op and json
    resp_obj = Mock()
    resp_obj.status_code = 200
    resp_obj.raise_for_status = Mock()
    resp_obj.json = Mock(return_value={"success": True, "errorCode": 0, "totalCount": 0})
    client.session.post = Mock(return_value=resp_obj)
    req = schemas.SearchOrdersQueryRequest(
        filter=schemas.GatewayOrderFilter(accountId=1, statuses=[schemas.OrderStatus.Open])
    )
    result = client.query_orders_v2(req)
    assert result.orders is None
    assert (
        schemas.assess_search_orders_completeness(result)
        == schemas.CompletenessAssessment.UNKNOWN
    )


def test_pagination_unknown_on_orders_none():
    client = _client()

    def _query(request):
        return schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=None,
            totalCount=0,
        )

    client.query_orders_v2 = Mock(side_effect=_query)
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=10,
        max_pages=3,
    )
    assert result.state == schemas.PaginationResultState.UNKNOWN


def test_pagination_complete_multi_page():
    client = _client()
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _order(oid):
        return schemas.OrderModel(
            id=oid,
            accountId=1,
            contractId="CON.F.US.MNQ.M26",
            symbolId="MNQ",
            creationTimestamp=now,
            updateTimestamp=now,
            status=schemas.OrderStatus.Open,
            type=schemas.OrderType.Limit,
            side=schemas.OrderSide.Bid,
            size=1,
            fillVolume=0,
        )

    def _query_side_effect(request):
        if request.page_offset == 0:
            return schemas.SearchOrdersQueryResponse(
                success=True,
                errorCode=schemas.SearchOrderErrorCode.Success,
                orders=[_order(1), _order(2)],
                totalCount=3,
            )
        return schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=[_order(3)],
            totalCount=3,
        )

    client.query_orders_v2 = Mock(side_effect=_query_side_effect)
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=2,
        max_pages=5,
    )
    assert result.state == schemas.PaginationResultState.COMPLETE
    assert len(result.orders) == 3
    assert result.pages_consumed == 2
    first_call = client.query_orders_v2.call_args_list[0].args[0]
    assert first_call.include_total_count is True
    assert first_call.sort_by == schemas.OrderSortField.Id
    assert first_call.sort_direction == schemas.SortDirection.Asc


def test_pagination_duplicate_within_page_unknown():
    client = _client()
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _order(oid):
        return schemas.OrderModel(
            id=oid,
            accountId=1,
            contractId="CON.F.US.MNQ.M26",
            symbolId="MNQ",
            creationTimestamp=now,
            updateTimestamp=now,
            status=schemas.OrderStatus.Open,
            type=schemas.OrderType.Limit,
            side=schemas.OrderSide.Bid,
            size=1,
            fillVolume=0,
        )

    client.query_orders_v2 = Mock(
        return_value=schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=[_order(1), _order(1)],
            totalCount=2,
        )
    )
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=10,
        max_pages=3,
    )
    assert result.state == schemas.PaginationResultState.UNKNOWN


def test_pagination_duplicate_across_pages_unknown():
    client = _client()
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _order(oid):
        return schemas.OrderModel(
            id=oid,
            accountId=1,
            contractId="CON.F.US.MNQ.M26",
            symbolId="MNQ",
            creationTimestamp=now,
            updateTimestamp=now,
            status=schemas.OrderStatus.Open,
            type=schemas.OrderType.Limit,
            side=schemas.OrderSide.Bid,
            size=1,
            fillVolume=0,
        )

    def _query(request):
        if request.page_offset == 0:
            return schemas.SearchOrdersQueryResponse(
                success=True,
                errorCode=schemas.SearchOrderErrorCode.Success,
                orders=[_order(1), _order(2)],
                totalCount=3,
            )
        return schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=[_order(2)],
            totalCount=3,
        )

    client.query_orders_v2 = Mock(side_effect=_query)
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=2,
        max_pages=5,
    )
    assert result.state == schemas.PaginationResultState.UNKNOWN


def test_pagination_duplicate_cannot_fake_complete_unique_count():
    """Duplicate IDs must not silently satisfy totalCount equality as COMPLETE."""
    client = _client()
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _order(oid):
        return schemas.OrderModel(
            id=oid,
            accountId=1,
            contractId="CON.F.US.MNQ.M26",
            symbolId="MNQ",
            creationTimestamp=now,
            updateTimestamp=now,
            status=schemas.OrderStatus.Open,
            type=schemas.OrderType.Limit,
            side=schemas.OrderSide.Bid,
            size=1,
            fillVolume=0,
        )

    # Two rows, same id, totalCount=1 — naive dedupe would look complete.
    client.query_orders_v2 = Mock(
        return_value=schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=[_order(7), _order(7)],
            totalCount=1,
        )
    )
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=10,
        max_pages=3,
    )
    assert result.state == schemas.PaginationResultState.UNKNOWN


def test_pagination_total_count_drift_unknown():
    client = _client()
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def _order(oid):
        return schemas.OrderModel(
            id=oid,
            accountId=1,
            contractId="CON.F.US.MNQ.M26",
            symbolId="MNQ",
            creationTimestamp=now,
            updateTimestamp=now,
            status=schemas.OrderStatus.Open,
            type=schemas.OrderType.Limit,
            side=schemas.OrderSide.Bid,
            size=1,
            fillVolume=0,
        )

    def _query(request):
        if request.page_offset == 0:
            return schemas.SearchOrdersQueryResponse(
                success=True,
                errorCode=schemas.SearchOrderErrorCode.Success,
                orders=[_order(1)],
                totalCount=2,
            )
        return schemas.SearchOrdersQueryResponse(
            success=True,
            errorCode=schemas.SearchOrderErrorCode.Success,
            orders=[_order(2)],
            totalCount=3,
        )

    client.query_orders_v2 = Mock(side_effect=_query)
    result = client.query_orders_v2_paginated(
        account_id=1,
        statuses=[schemas.OrderStatus.Open],
        page_size=1,
        max_pages=5,
    )
    assert result.state == schemas.PaginationResultState.UNKNOWN


def test_pagination_rejects_page_size_non_positive():
    client = _client()
    with pytest.raises(Exception):
        client.query_orders_v2_paginated(1, [schemas.OrderStatus.Open], page_size=0, max_pages=1)


def test_observe_v2_order_namespace():
    now = datetime(2026, 2, 1, tzinfo=timezone.utc)
    order = schemas.OrderModel(
        id=5,
        accountId=1,
        contractId="CON.F.US.MNQ.M26",
        symbolId="MNQ",
        creationTimestamp=now,
        updateTimestamp=now,
        status=schemas.OrderStatus.Open,
        type=schemas.OrderType.Limit,
        side=schemas.OrderSide.Bid,
        size=1,
        fillVolume=0,
    )
    obs = schemas.observe_v2_order(order, now)
    assert obs.status_namespace_id == schemas.StatusNamespaceId.V2_QUERY_CONTRACT_STATUS
    assert obs.source_endpoint == "/api/Order/v2/query"
