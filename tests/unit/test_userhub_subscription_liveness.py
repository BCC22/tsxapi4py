from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pytest

from tsxapipy.api.client import APIClient
from tsxapipy.api.schemas import SubscriptionState
from tsxapipy.real_time.user_hub_stream import UserHubStream
from tsxapipy.real_time.stream_state import StreamConnectionState


def _stream_without_network(**callback_kwargs):
    api_client = Mock(spec=APIClient)
    api_client.current_token = "test-token"
    with patch.object(UserHubStream, "_prepare_websocket_url_base"), patch.object(
        UserHubStream, "_reinitialize_token_and_url"
    ), patch.object(UserHubStream, "_build_connection"):
        stream = UserHubStream(
            api_client=api_client, account_id_to_watch=1, **callback_kwargs
        )
    return stream


def test_initial_subscription_state_not_requested():
    stream = _stream_without_network()
    assert stream.subscription_state == SubscriptionState.NOT_REQUESTED


def test_subscribe_requested_from_not_requested_to_pending():
    stream = _stream_without_network()
    assert stream.apply_subscription_event("subscribe_requested") is True
    assert stream.subscription_state == SubscriptionState.PENDING


def test_send_succeeded_to_sent_unverified():
    stream = _stream_without_network()
    stream.apply_subscription_event("subscribe_requested")
    assert stream.apply_subscription_event("subscription_send_succeeded") is True
    assert stream.subscription_state == SubscriptionState.SENT_UNVERIFIED


def test_transport_close_before_subscribe_stays_not_requested():
    stream = _stream_without_network()
    assert stream.apply_subscription_event("transport_close_or_error") is False
    assert stream.subscription_state == SubscriptionState.NOT_REQUESTED


def test_transport_close_after_pending_goes_gap():
    stream = _stream_without_network()
    stream.apply_subscription_event("subscribe_requested")
    assert stream.apply_subscription_event("transport_close_or_error") is True
    assert stream.subscription_state == SubscriptionState.GAP
    assert stream.reconnect_generation == 1


def test_abandoned_stays_abandoned_on_transport():
    stream = _stream_without_network()
    stream.apply_subscription_event("explicit_stop")
    assert stream.subscription_state == SubscriptionState.ABANDONED
    assert stream.apply_subscription_event("transport_close_or_error") is False
    assert stream.subscription_state == SubscriptionState.ABANDONED


def test_abandoned_cannot_be_revived_by_subscribe():
    stream = _stream_without_network()
    stream.apply_subscription_event("explicit_stop")
    assert stream.apply_subscription_event("subscribe_requested") is False
    assert stream.subscription_state == SubscriptionState.ABANDONED


def test_invalid_transition_records_evidence():
    stream = _stream_without_network()
    stream.apply_subscription_event("subscribe_requested")
    assert stream.apply_subscription_event("subscribe_requested") is False
    assert len(stream._subscription_invalid_transitions) == 1
    assert stream._subscription_invalid_transitions[0]["event"] == "subscribe_requested"


def test_resubscription_from_gap_to_pending():
    stream = _stream_without_network()
    stream.apply_subscription_event("subscribe_requested")
    stream.apply_subscription_event("transport_close_or_error")
    assert stream.apply_subscription_event("resubscription_begins") is True
    assert stream.subscription_state == SubscriptionState.PENDING


def test_get_liveness_snapshot_fields():
    stream = _stream_without_network()
    stream.connection_status = StreamConnectionState.CONNECTED
    snap = stream.get_liveness_snapshot()
    assert snap.connection_state == StreamConnectionState.CONNECTED
    assert snap.subscription_state == SubscriptionState.NOT_REQUESTED
    assert snap.reconnect_generation == 0
    assert snap.keepalive_interval_s == 10.0
    assert isinstance(snap.observed_at_utc, datetime)


def test_on_close_applies_transport_event():
    stream = _stream_without_network()
    stream.apply_subscription_event("subscribe_requested")
    stream._on_close()
    assert stream.subscription_state == SubscriptionState.GAP


def test_callback_reenters_snapshot_without_deadlock():
    seen = []

    def on_sub(prev, nxt, observed_at, mono):
        snap = stream.get_liveness_snapshot()
        seen.append((snap.subscription_state, nxt))

    stream = _stream_without_network(on_subscription_state_change_callback=on_sub)
    stream.apply_subscription_event("subscribe_requested")
    assert seen[0][0] == SubscriptionState.PENDING
    assert seen[0][1] == SubscriptionState.PENDING


def test_callback_sees_completed_new_state_after_mutation():
    observed = []

    def on_sub(prev, nxt, observed_at, mono):
        observed.append((prev, nxt, stream.subscription_state))

    stream = _stream_without_network(on_subscription_state_change_callback=on_sub)
    stream.apply_subscription_event("subscribe_requested")
    assert observed[0][0] == SubscriptionState.NOT_REQUESTED
    assert observed[0][1] == SubscriptionState.PENDING
    assert observed[0][2] == SubscriptionState.PENDING


def _to_sent_unverified(stream):
    stream.apply_subscription_event("subscribe_requested")
    stream.apply_subscription_event("subscription_send_succeeded")
    assert stream.subscription_state == SubscriptionState.SENT_UNVERIFIED


def test_order_event_receipt_leaves_sent_unverified():
    stream = _stream_without_network()
    _to_sent_unverified(stream)
    stream._handle_order_update([{"id": 1, "status": 1}])
    assert stream.subscription_state == SubscriptionState.SENT_UNVERIFIED
    assert stream.subscription_state != SubscriptionState.ACTIVE_ACKNOWLEDGED


def test_trade_event_receipt_leaves_sent_unverified():
    stream = _stream_without_network()
    _to_sent_unverified(stream)
    stream._handle_user_trade_update([{"id": 1}])
    assert stream.subscription_state == SubscriptionState.SENT_UNVERIFIED


def test_account_and_position_events_cannot_create_active():
    stream = _stream_without_network()
    _to_sent_unverified(stream)
    stream._handle_account_update([{"id": 1}])
    stream._handle_position_update([{"id": 1}])
    assert stream.subscription_state == SubscriptionState.SENT_UNVERIFIED


def test_event_silence_is_noop():
    stream = _stream_without_network()
    _to_sent_unverified(stream)
    before = stream.get_liveness_snapshot()
    # no event applied
    after = stream.get_liveness_snapshot()
    assert after.subscription_state == before.subscription_state
    assert after.reconnect_generation == before.reconnect_generation
