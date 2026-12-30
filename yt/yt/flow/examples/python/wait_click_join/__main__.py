import logging
import re

from yt.yt.flow.library.python.companion import Pipeline
from yt.yt.flow.library.python.companion.computation import RowFunction

pipeline = Pipeline()
log = logging.getLogger(__name__)


def _parse_duration_seconds(duration_str):
    """Parse duration string like '10s', '1m', '1h' into seconds."""
    match = re.match(r"^(\d+)([smh])$", duration_str.lower())
    if match:
        value = int(match.group(1))
        unit = match.group(2)
        if unit == "s":
            return value
        elif unit == "m":
            return value * 60
        elif unit == "h":
            return value * 3600
    raise ValueError(f"Cannot parse duration: {duration_str}")


# [BEGIN join]
@pipeline.computation("join")
class JoinProcessFunction(RowFunction):
    """Joins hit and action streams using external state and timers."""

    def on_message(self, message, output, ctx):
        stream_id = message.stream_id

        if stream_id == "hit":
            hit_id = message.payload["hit_id"]
            hit_time = message.payload["hit_time"]
            hit_payload = message.payload["hit_payload"]
        elif stream_id == "action":
            hit_id = message.payload["hit_id"]
            hit_time = message.payload["hit_time"]
        else:
            raise ValueError(f"Unknown streamId: {stream_id}")

        wait_time = _parse_duration_seconds(ctx.parameters["wait_for_actions"])
        max_time = hit_time + wait_time

        if message.event_timestamp >= max_time:
            log.warning(
                "Message is out of wait range, skip (HitId: %s, HitTime: %s, MaxTime: %s)",
                hit_id,
                hit_time,
                max_time,
            )
            return

        if message.event_timestamp < ctx.min_watermark:
            log.warning(
                "Late message, skip (HitId: %s, EventTimestamp: %s, InputEventWatermark: %s)",
                hit_id,
                message.event_timestamp,
                ctx.min_watermark,
            )
            return

        state = ctx.external_state("/join-state", message)

        if stream_id == "hit":
            state.update(hit_payload=hit_payload)
        else:
            action_time = message.payload["action_time"]
            is_click = message.payload["is_click"]
            if is_click:
                state.update(click_time=action_time)
            else:
                state.update(show_time=action_time)

        output.add_timer(max_time, hit_time)

    # [END join]

    # [BEGIN on_timer]
    def on_timer(self, timer, output, ctx):
        hit_id = timer.key["hit_id"]

        state = ctx.external_state("/join-state", timer)

        if timer.stream_id == "timer":
            show_time = state.get("show_time")
            hit_payload = state.get("hit_payload")

            if show_time is not None and hit_payload is not None and show_time != 0:
                hit_time = timer.key["hit_time"]
                click_time = state.get("click_time")

                is_click = click_time is not None and click_time != 0
                output.emit(
                    "joined_action",
                    {
                        "hit_id": hit_id,
                        "hit_time": hit_time,
                        "show_time": show_time,
                        "hit_payload": hit_payload,
                        "is_click": is_click,
                        "click_time": click_time if is_click else 0,
                    },
                )

            state.clear()
        else:
            raise ValueError(f"Unknown streamId: {timer.stream_id}")

    # [END on_timer]


if __name__ == "__main__":
    pipeline.run()
