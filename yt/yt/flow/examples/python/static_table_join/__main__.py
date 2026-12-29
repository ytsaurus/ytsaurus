from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


@pipeline.computation("reference_loader")
def load_reference(message, output, ctx):
    name = message.payload["name"]
    ctx.external_state("/reference_state", message).update(normalized_name=name.strip().lower())


@pipeline.computation("enricher")
def enrich(message, output, ctx):
    state = ctx.joined_external_state("/reference_state", message)
    normalized_name = state.get_raw("normalized_name")
    if normalized_name is None:
        return

    output.emit("enriched", {"key": message.payload["key"], "name": normalized_name})


if __name__ == "__main__":
    pipeline.run()
