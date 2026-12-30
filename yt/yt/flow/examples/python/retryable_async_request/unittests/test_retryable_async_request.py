from yt.yt.flow.examples.python.retryable_async_request import __main__ as example
from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema

from types import SimpleNamespace


def test_failed_request_retries_until_success(monkeypatch):
    now = 1000
    monkeypatch.setattr(example, "time", SimpleNamespace(time=lambda: now))
    harness = ComputationHarness(
        example.RequestProcessorFunction,
        streams={
            "request": schema(request_id="uint64", key="uint64", request="string"),
            "response": schema(request_id="uint64", key="uint64", length="int64"),
        },
        key_schema=schema(request_id="uint64"),
        internal_states={"request-state"},
    )
    key = harness.build_key(request_id=1)
    request = harness.build_message("request", {"request_id": 1, "key": 17, "request": "hello"}, key=key)
    result = harness.process([request])

    for failed_attempts, expected_deadline in enumerate((1005, 1010), start=1):
        assert result.messages == []
        assert result.internal_state("request-state", key)["failed_attempts"] == failed_attempts
        [scheduled_timer] = result.timers
        assert scheduled_timer.trigger_timestamp == expected_deadline
        now = expected_deadline
        timer = harness.build_timer(key=key, trigger_timestamp=scheduled_timer.trigger_timestamp, stream_id="delay")
        result = harness.process(
            timers=[timer],
            internal_states={"request-state": {key: result.internal_state_raw("request-state", key)}},
        )

    [response] = result.messages
    assert dict(response.payload.as_mapping()) == {"request_id": 1, "key": 17, "length": 5}
    assert result.timers == []
    assert result.internal_state_is_reset("request-state", key)
