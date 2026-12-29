from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


@pipeline.computation("mapper")
def word_count_mapper(message, output, ctx):
    state = ctx.state("word-state", message)
    data = state.get_or_default({"word": message.payload["word"], "count": 0})
    data["count"] += 1


if __name__ == "__main__":
    pipeline.run()
