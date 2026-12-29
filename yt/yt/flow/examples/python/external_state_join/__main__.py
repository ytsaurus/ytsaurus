from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


@pipeline.computation("lookup_join")
def lookup_join(message, output, ctx):
    name = ctx.joined_external_state("/reference", message).get_raw("name")
    if name is None:
        return

    output.emit("enriched", {"key": message.payload["key"], "name": name})


if __name__ == "__main__":
    pipeline.run()
