from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


@pipeline.computation("reader", source=True)
def read_message(message, output, ctx):
    """Consume the source message without emitting output."""


if __name__ == "__main__":
    pipeline.run()
