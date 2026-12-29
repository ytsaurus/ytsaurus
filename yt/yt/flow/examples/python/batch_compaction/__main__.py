from yt.yt.flow.library.python.companion import Pipeline

pipeline = Pipeline()


# [BEGIN event_compactor]
@pipeline.computation("compactor", mode="batch")
def compact_events(events, output, ctx):
    # Insertion order makes the group order deterministic for Swift replay.
    groups = {}
    for event in events:
        groups.setdefault(event.key["word"], []).append(event)
    for word, group in groups.items():
        output.for_parents(group).emit(
            "compacted", {"word": word, "count": sum(event.payload["count"] for event in group)}
        )


# [END event_compactor]


@pipeline.computation("writer")
def write_total(message, output, ctx):
    state = ctx.state("total-state", message)
    data = state.get_or_default({"word": message.payload["word"], "count": 0})
    data["count"] += message.payload["count"]
    # Persist a new state even when its first batch contributes zero.
    state.set(data)


if __name__ == "__main__":
    pipeline.run()
