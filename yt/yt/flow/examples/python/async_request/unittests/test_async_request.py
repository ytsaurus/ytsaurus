from yt.yt.flow.examples.python.async_request.__main__ import keep_state, process_request
from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema


def test_response_contributes_to_total_length():
    streams = {
        "event": schema(key="uint64", data="string"),
        "request": schema(request_id="uint64", key="uint64", request="string"),
        "response": schema(request_id="uint64", key="uint64", length="int64"),
    }
    state = ComputationHarness(
        keep_state,
        mode="row",
        streams=streams,
        key_schema=schema(key="uint64"),
        external_states={"/state": schema(total_length="int64")},
    )
    processor = ComputationHarness(
        process_request,
        mode="row",
        streams=streams,
        key_schema=schema(request_id="uint64"),
    )

    key = state.build_key(key=17)
    event = state.build_message("event", {"key": 17, "data": "hello"}, key=key)
    [request] = state.process([event]).messages
    request_id = request.payload["request_id"]
    processor_key = processor.build_key(request_id=request_id)
    request = processor.build_message("request", request.payload.as_mapping(), key=processor_key)
    [response] = processor.process([request]).messages

    assert response.payload["request_id"] == request_id
    assert response.payload["key"] == 17
    response = state.build_message("response", response.payload.as_mapping(), key=key)
    first = state.process([response])
    assert first.external_state("/state", key)["total_length"] == 5

    result = state.process([response], external_states={"/state": {key: first.external_state_raw("/state", key)}})
    assert result.external_state("/state", key)["total_length"] == 10
