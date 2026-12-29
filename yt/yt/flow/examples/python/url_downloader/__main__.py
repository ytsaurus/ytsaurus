# [BEGIN example]
import time

from yt.yt.flow.library.python.companion import Pipeline
from yt.yt.flow.library.python.companion.computation import RowFunction

pipeline = Pipeline()


@pipeline.computation("url_downloader")
class UrlDownloadFunction(RowFunction):
    """Groups URLs by host, processes them with a timer-driven loop."""

    def on_message(self, message, output, ctx):
        host = message.payload["host"]
        url = message.payload["url"]

        state = ctx.state("host-state", message)
        data = state.get_or_default({"host": host, "pending_urls": []})
        data["pending_urls"].append(url)

        output.add_timer(int(time.time()) + 5)

    def on_timer(self, timer, output, ctx):
        state = ctx.state("host-state", timer)
        data = state.get_or_default(None)
        if not data or not data.get("pending_urls"):
            state.clear()
            return

        host = data["host"]
        for url in list(data["pending_urls"]):
            result = _process_url(url)
            output.emit("processed_urls", {"host": host, "url": url, "data": result})

        state.clear()


def _process_url(url: str) -> str:
    digits = sum(1 for c in url if c.isdigit())
    return f"length: {len(url)}, digits: {digits}"


if __name__ == "__main__":
    pipeline.run()
# [END example]
