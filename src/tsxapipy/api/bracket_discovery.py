# tsxapipy/api/bracket_discovery.py
"""M1.2d offline child-discovery helper (non-authoritative until M1.4)."""
from __future__ import annotations

from enum import Enum
from typing import FrozenSet, List, Literal, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from .schemas import OrderStatusObservation, OrderType, StatusNamespaceId


class ObservationClass(str, Enum):
    EXCLUDED = "EXCLUDED"
    UNPARSED_UNKNOWN = "UNPARSED_UNKNOWN"
    UNLINKED_UNKNOWN = "UNLINKED_UNKNOWN"
    LINKED_UNKNOWN_ROLE = "LINKED_UNKNOWN_ROLE"
    CONFLICTING_LINKAGE = "CONFLICTING_LINKAGE"
    CONFLICTING_ROLE = "CONFLICTING_ROLE"
    PROHIBITED_NAMESPACE = "PROHIBITED_NAMESPACE"
    STOP_CHILD_CANDIDATE = "STOP_CHILD_CANDIDATE"
    TARGET_CHILD_CANDIDATE = "TARGET_CHILD_CANDIDATE"


class RoleOutcomeState(str, Enum):
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"
    HYPOTHESIS = "HYPOTHESIS"
    AMBIGUOUS = "AMBIGUOUS"


class BracketRolePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    stop_order_types: FrozenSet[OrderType]
    target_order_types: FrozenSet[OrderType]


class RoleDiscoveryResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    role: Literal["STOP", "TARGET"]
    state: RoleOutcomeState
    candidate_order_id: Optional[int] = None


class BracketChildDiscoveryResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    stop: RoleDiscoveryResult
    target: RoleDiscoveryResult
    two_child_hypothesis: bool
    unknown_order_ids: Tuple[int, ...]
    conflicting_order_ids: Tuple[int, ...]
    excluded_order_ids: Tuple[int, ...]
    unknown_observation_count: int


def _positive_linkage(order, parent_order_id: int) -> bool:
    return (
        order.parent_order_id is not None and order.parent_order_id == parent_order_id
    ) or (order.linked_order_id is not None and order.linked_order_id == parent_order_id)


def _conflicting_linkage(order, parent_order_id: int) -> bool:
    po = order.parent_order_id
    lo = order.linked_order_id
    if po is not None and lo is not None and po != lo:
        # both present and disagree with each other
        if po == parent_order_id or lo == parent_order_id:
            return True
        return True
    return False


def classify_observation(
    obs: OrderStatusObservation,
    account_id: int,
    contract_id: str,
    parent_order_id: int,
    role_policy: BracketRolePolicy,
) -> Tuple[str, Optional[int]]:
    # Namespace gate runs before account/contract/linkage/role analysis.
    if obs.status_namespace_id == StatusNamespaceId.ORDER_HANDLER_STATUS:
        oid = None
        if obs.parsed_order is not None:
            order = obs.parsed_order
            if isinstance(order.id, int) and order.id > 0:
                oid = order.id
        return ObservationClass.PROHIBITED_NAMESPACE.value, oid

    if obs.parsed_order is None:
        return ObservationClass.UNPARSED_UNKNOWN.value, None

    order = obs.parsed_order
    oid = order.id if isinstance(order.id, int) and order.id > 0 else None

    if order.account_id != account_id or order.contract_id != contract_id:
        return ObservationClass.EXCLUDED.value, oid

    if _conflicting_linkage(order, parent_order_id):
        return ObservationClass.CONFLICTING_LINKAGE.value, oid

    if not _positive_linkage(order, parent_order_id):
        return ObservationClass.UNLINKED_UNKNOWN.value, oid

    in_stop = order.type in role_policy.stop_order_types
    in_target = order.type in role_policy.target_order_types
    if in_stop and in_target:
        return ObservationClass.CONFLICTING_ROLE.value, oid
    if not in_stop and not in_target:
        return ObservationClass.LINKED_UNKNOWN_ROLE.value, oid
    if in_stop:
        return ObservationClass.STOP_CHILD_CANDIDATE.value, oid
    return ObservationClass.TARGET_CHILD_CANDIDATE.value, oid


def _aggregate_role(role: Literal["STOP", "TARGET"], candidate_ids: List[int]) -> RoleDiscoveryResult:
    seen = set()
    uniq = []
    dup = False
    for i in candidate_ids:
        if i in seen:
            dup = True
        else:
            seen.add(i)
            uniq.append(i)
    if dup or len(uniq) > 1:
        return RoleDiscoveryResult(role=role, state=RoleOutcomeState.AMBIGUOUS, candidate_order_id=None)
    if len(uniq) == 1:
        return RoleDiscoveryResult(role=role, state=RoleOutcomeState.HYPOTHESIS, candidate_order_id=uniq[0])
    return RoleDiscoveryResult(role=role, state=RoleOutcomeState.INSUFFICIENT_EVIDENCE, candidate_order_id=None)


def hypothesize_bracket_children(
    account_id: int,
    contract_id: str,
    parent_order_id: int,
    parent_custom_tag: Optional[str],
    observations: Sequence[OrderStatusObservation],
    role_policy: BracketRolePolicy,
) -> BracketChildDiscoveryResult:
    _ = parent_custom_tag
    stop_ids = []  # type: List[int]
    target_ids = []  # type: List[int]
    unknown_ids = []  # type: List[int]
    conflicting_ids = []  # type: List[int]
    excluded_ids = []  # type: List[int]
    unknown_observation_count = 0
    parent_linked_unknown_or_conflict = False

    for obs in observations:
        cls, oid = classify_observation(obs, account_id, contract_id, parent_order_id, role_policy)
        if cls == ObservationClass.UNPARSED_UNKNOWN.value:
            unknown_observation_count += 1
            continue
        if cls == ObservationClass.PROHIBITED_NAMESPACE.value:
            # Fail-closed: never a STOP/TARGET candidate; retain evidence.
            parent_linked_unknown_or_conflict = True
            if oid is not None:
                conflicting_ids.append(oid)
            else:
                unknown_observation_count += 1
            continue
        if cls == ObservationClass.EXCLUDED.value:
            if oid is not None:
                excluded_ids.append(oid)
            continue
        if cls == ObservationClass.UNLINKED_UNKNOWN.value:
            continue
        if cls in (
            ObservationClass.CONFLICTING_LINKAGE.value,
            ObservationClass.CONFLICTING_ROLE.value,
        ):
            parent_linked_unknown_or_conflict = True
            if oid is not None:
                conflicting_ids.append(oid)
            continue
        if cls == ObservationClass.LINKED_UNKNOWN_ROLE.value:
            parent_linked_unknown_or_conflict = True
            if oid is not None:
                unknown_ids.append(oid)
            continue
        if cls == ObservationClass.STOP_CHILD_CANDIDATE.value:
            if oid is None:
                unknown_observation_count += 1
            else:
                stop_ids.append(oid)
            continue
        if cls == ObservationClass.TARGET_CHILD_CANDIDATE.value:
            if oid is None:
                unknown_observation_count += 1
            else:
                target_ids.append(oid)

    stop = _aggregate_role("STOP", stop_ids)
    target = _aggregate_role("TARGET", target_ids)

    two = (
        stop.state == RoleOutcomeState.HYPOTHESIS
        and target.state == RoleOutcomeState.HYPOTHESIS
        and stop.candidate_order_id is not None
        and target.candidate_order_id is not None
        and stop.candidate_order_id != target.candidate_order_id
        and stop.candidate_order_id > 0
        and target.candidate_order_id > 0
        and len(unknown_ids) == 0
        and len(conflicting_ids) == 0
        and unknown_observation_count == 0
        and not parent_linked_unknown_or_conflict
    )

    return BracketChildDiscoveryResult(
        stop=stop,
        target=target,
        two_child_hypothesis=two,
        unknown_order_ids=tuple(unknown_ids),
        conflicting_order_ids=tuple(conflicting_ids),
        excluded_order_ids=tuple(excluded_ids),
        unknown_observation_count=unknown_observation_count,
    )
