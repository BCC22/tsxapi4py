from datetime import datetime, timezone
from typing import Optional
from unittest.mock import Mock

import pytest

from tsxapipy.api.bracket_discovery import (
    BracketRolePolicy,
    ObservationClass,
    RoleOutcomeState,
    classify_observation,
    hypothesize_bracket_children,
)
from tsxapipy.api import schemas


def _policy():
    return BracketRolePolicy(
        stop_order_types=frozenset([schemas.OrderType.Stop]),
        target_order_types=frozenset([schemas.OrderType.Limit]),
    )


def _order(
    order_id: int,
    order_type: schemas.OrderType,
    parent_order_id: Optional[int] = None,
    linked_order_id: Optional[int] = None,
):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return schemas.OrderModel(
        id=order_id,
        accountId=1,
        contractId="CON.F.US.MNQ.M26",
        symbolId="MNQ",
        creationTimestamp=now,
        updateTimestamp=now,
        status=schemas.OrderStatus.Open,
        type=order_type,
        side=schemas.OrderSide.Bid,
        size=1,
        fillVolume=0,
        parentOrderId=parent_order_id,
        linkedOrderId=linked_order_id,
    )


def _obs(
    order: Optional[schemas.OrderModel],
    namespace=schemas.StatusNamespaceId.V2_QUERY_CONTRACT_STATUS,
):
    if order is None:
        return schemas.OrderStatusObservation(
            parsed_order=None,
            status_raw=1,
            status_namespace_id=namespace,
            observed_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
            source_endpoint="/api/Order/v2/query",
        )
    if namespace == schemas.StatusNamespaceId.V2_QUERY_CONTRACT_STATUS:
        return schemas.observe_v2_order(order, datetime(2026, 1, 1, tzinfo=timezone.utc))
    return schemas.OrderStatusObservation(
        parsed_order=order,
        status_raw=int(order.status),
        status_namespace_id=namespace,
        observed_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
        source_endpoint="order_handler",
    )


def test_unlinked_stop_not_candidate():
    stop = _order(10, schemas.OrderType.Stop)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[_obs(stop)],
        role_policy=_policy(),
    )
    assert result.stop.state == RoleOutcomeState.INSUFFICIENT_EVIDENCE
    assert result.two_child_hypothesis is False


def test_clean_two_child_hypothesis():
    stop = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    target = _order(12, schemas.OrderType.Limit, parent_order_id=100)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[_obs(stop), _obs(target)],
        role_policy=_policy(),
    )
    assert result.two_child_hypothesis is True
    assert result.stop.candidate_order_id == 11
    assert result.target.candidate_order_id == 12


def test_linked_unknown_role_blocks_hypothesis():
    unknown = _order(13, schemas.OrderType.Market, parent_order_id=100)
    stop = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    target = _order(12, schemas.OrderType.Limit, parent_order_id=100)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[_obs(stop), _obs(target), _obs(unknown)],
        role_policy=_policy(),
    )
    assert result.two_child_hypothesis is False
    assert 13 in result.unknown_order_ids


def test_duplicate_order_ids_ambiguous_role():
    stop_a = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    stop_b = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    target = _order(12, schemas.OrderType.Limit, parent_order_id=100)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[_obs(stop_a), _obs(stop_b), _obs(target)],
        role_policy=_policy(),
    )
    assert result.stop.state == RoleOutcomeState.AMBIGUOUS
    assert result.two_child_hypothesis is False


def test_order_handler_stop_prohibited_not_candidate():
    stop = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    obs = _obs(stop, namespace=schemas.StatusNamespaceId.ORDER_HANDLER_STATUS)
    cls, oid = classify_observation(obs, 1, "CON.F.US.MNQ.M26", 100, _policy())
    assert cls == ObservationClass.PROHIBITED_NAMESPACE.value
    assert oid == 11
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[obs],
        role_policy=_policy(),
    )
    assert result.two_child_hypothesis is False
    assert 11 in result.conflicting_order_ids
    assert result.stop.state == RoleOutcomeState.INSUFFICIENT_EVIDENCE


def test_order_handler_target_prohibited_not_candidate():
    target = _order(12, schemas.OrderType.Limit, parent_order_id=100)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[_obs(target, namespace=schemas.StatusNamespaceId.ORDER_HANDLER_STATUS)],
        role_policy=_policy(),
    )
    assert result.two_child_hypothesis is False
    assert 12 in result.conflicting_order_ids


def test_clean_pair_plus_order_handler_blocks_hypothesis():
    stop = _order(11, schemas.OrderType.Stop, parent_order_id=100)
    target = _order(12, schemas.OrderType.Limit, parent_order_id=100)
    foreign = _order(99, schemas.OrderType.Stop, parent_order_id=100)
    result = hypothesize_bracket_children(
        account_id=1,
        contract_id="CON.F.US.MNQ.M26",
        parent_order_id=100,
        parent_custom_tag="parent-tag",
        observations=[
            _obs(stop),
            _obs(target),
            _obs(foreign, namespace=schemas.StatusNamespaceId.ORDER_HANDLER_STATUS),
        ],
        role_policy=_policy(),
    )
    assert result.two_child_hypothesis is False
    assert 99 in result.conflicting_order_ids
