from yt.yt.flow.examples.python.url_downloader.__main__ import UrlDownloadFunction
from yt.yt.flow.library.python.companion.test_harness import ComputationHarness, schema


def test_timer_processes_urls_in_arrival_order():
    harness = ComputationHarness(
        UrlDownloadFunction,
        streams={
            "urls": schema(host="string", url="string"),
            "processed_urls": schema(host="string", url="string", data="string"),
        },
        key_schema=schema(host="string"),
        internal_states={"host-state"},
    )
    key = harness.build_key(host="example.com")
    urls = ["https://example.com/1", "https://example.com/23"]
    messages = [harness.build_message("urls", key=key, host="example.com", url=url) for url in urls]
    pending = harness.process(messages)
    assert pending.messages == []
    assert len(pending.timers) == 2

    timer = harness.build_timer(key=key, trigger_timestamp=pending.timers[0].trigger_timestamp, stream_id="timer")
    result = harness.process(
        timers=[timer],
        internal_states={"host-state": {key: pending.internal_state_raw("host-state", key)}},
    )

    assert [message.payload["url"] for message in result.messages] == urls
    assert [message.payload["data"] for message in result.messages] == [
        "length: 21, digits: 1",
        "length: 22, digits: 2",
    ]
    assert result.internal_state_is_reset("host-state", key)
    assert harness.process(timers=[timer]).messages == []
