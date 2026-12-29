# [BEGIN example]
import logging
import random

from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()
log = logging.getLogger(__name__)


@pipeline.computation("state")
def keep_state(message, output, ctx):
    """Sends requests for events; accumulates total_length for responses."""

    stream_id = message.stream_id

    if stream_id == "event":
        key = message.payload["key"]
        data = message.payload["data"]
        request_id = random.getrandbits(64)
        output.emit("request", {"request_id": request_id, "key": key, "request": data})

    elif stream_id == "response":
        length = message.payload["length"]
        request_id = message.payload["request_id"]
        log.debug("Received response (RequestId: %s)", request_id)

        state = ctx.external_state("/state", message)
        state.update(total_length=state.as_mapping().get("total_length", 0) + length)
    else:
        raise ValueError(f"Unknown stream_id: {stream_id}")


@pipeline.computation("processor")
def process_request(message, output, ctx):
    """Stateless: returns length of request string as response."""

    request_id = message.payload["request_id"]
    output.emit(
        "response", {"request_id": request_id, "key": message.payload["key"], "length": len(message.payload["request"])}
    )


if __name__ == "__main__":
    pipeline.run()
# [END example]
