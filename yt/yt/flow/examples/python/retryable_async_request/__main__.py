# [BEGIN example]
import logging
import random
import time

from yt.yt.flow.library.python.companion import Pipeline
from yt.yt.flow.library.python.companion.computation import RowFunction

pipeline = Pipeline()
log = logging.getLogger(__name__)

MAX_RETRIES = 3
DELAY_SECONDS = 5


def keep_state(message, output, ctx):
    """Routes event messages to requests and accumulates response lengths in external state."""

    stream_id = message.stream_id

    if stream_id == "event":
        key = message.payload["key"]
        data = message.payload["data"]
        request_id = random.getrandbits(64)
        output.emit("request", {"request_id": request_id, "key": key, "request": data})

    elif stream_id == "response":
        request_id = message.payload["request_id"]
        length = message.payload["length"]
        log.debug("Received response (RequestId: %s)", request_id)

        state = ctx.external_state("/state", message)
        state.update(total_length=state.as_mapping().get("total_length", 0) + length)
    else:
        raise ValueError(f"Unexpected stream_id: {stream_id}")


def _is_request_successful(request_id: int, failed_attempts: int) -> bool:
    return (request_id + failed_attempts) % MAX_RETRIES == 0


class RequestProcessorFunction(RowFunction):
    """Simulates request failures and retries with a timer."""

    def on_message(self, message, output, ctx):
        request_id = message.payload["request_id"]
        data = {
            "request_id": request_id,
            "key": message.payload["key"],
            "request": message.payload["request"],
            "failed_attempts": 0,
        }
        state = ctx.state("request-state", message)
        self._try_or_retry(state, data, output)

    def on_timer(self, timer, output, ctx):
        state = ctx.state("request-state", timer)
        data = state.get_or_default(None)
        if data is not None:
            self._try_or_retry(state, data, output)

    def _try_or_retry(self, state, data, output):
        request_id = data["request_id"]
        failed_attempts = data["failed_attempts"]

        if not _is_request_successful(request_id, failed_attempts):
            data["failed_attempts"] += 1
            state.set(data)
            output.add_timer(int(time.time()) + DELAY_SECONDS)
        else:
            key = data["key"]
            length = len(data["request"])

            output.emit("response", {"request_id": request_id, "key": key, "length": length})

            state.clear()


for computation_id, handler in (("state", keep_state), ("processor", RequestProcessorFunction)):
    pipeline.add(computation_id, handler)


if __name__ == "__main__":
    pipeline.run()
# [END example]
