"""One worker binary for both companion transports."""

from yt.yt.flow.library.python.companion import Pipeline


def main():
    pipeline = Pipeline()

    @pipeline.computation("reader", source=True)
    def read_row(message, output, ctx):
        builder = ctx.message_builder("data")
        builder.set("data", message.payload["data"])
        builder.set("event_ts", message.payload["event_ts"])
        output.add_message(builder.finish())

    @pipeline.computation("passthrough", mode="batch")
    def uppercase(events, output, ctx):
        for event in events:
            row = event.payload.as_mapping()
            output.for_parents([event]).emit("out", {"data": row["data"].upper(), "event_ts": row["event_ts"]})

    pipeline.run()


if __name__ == "__main__":
    main()
