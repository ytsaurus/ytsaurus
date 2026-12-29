from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


@pipeline.computation("mapper")
def text_mapper(message, output, ctx):
    text = message.payload["text"]
    output.emit("mapped", {"key": message.payload["key"], "text": text, "text_upper": text.upper()})


if __name__ == "__main__":
    pipeline.run()
