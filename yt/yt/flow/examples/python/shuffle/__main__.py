# #region shuffle_example
import json

from yt.yt.flow.library.python.companion import Pipeline

# #region shuffle_reader
pipeline = Pipeline()


@pipeline.computation("reader", source=True)
def map_event(message, output, ctx):
    event = json.loads(message.payload["data"])
    output.emit("event", {column: event.get(column) for column in ("value", "key_a", "key_b", "key_c", "key_d")})


# #endregion


# #region shuffle_reducer
@pipeline.computation("reducer")
def reduce_event(message, output, ctx):
    state = ctx.external_state("/shuffle-state", message)
    state.update({"count": state.as_mapping().get("count", 0) + 1})


# #endregion


if __name__ == "__main__":
    pipeline.run()

# #endregion
