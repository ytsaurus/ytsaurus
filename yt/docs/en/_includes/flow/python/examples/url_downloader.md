# URL Downloader in {{product-name}} Flow (Python)

This example shows how to collect URLs by host and process them when a [timer](../../../../flow/concepts/glossary.md#timer) fires. It simulates a download by calculating the length and digit count of each URL.

[Source code]({{source-root}}/yt/yt/flow/examples/python/url_downloader)

## Collect and process URLs {#structure} {#структура} {#key-patterns} {#ключевые-паттерны}

1. The `group_by_schema` field in the [pipeline spec](../../../../flow/concepts/glossary.md#spec-and-dynamic-spec) groups messages from the `urls` stream by host.
1. `UrlDownloadFunction.on_message()` appends the URL to the `pending_urls` list in the `host-state` internal YSON state. It updates the list in place. For each input message, it sets a timer for five seconds later.
1. When the timer fires, `on_timer()` processes the URLs in list order and publishes results to the `processed_urls` stream through `output.emit()`. It then clears the state. If the list is empty, the handler returns without emitting a message.

## Pipeline code {#pipeline-code} {#__main__py} {#url_download_functionpy}

The `@pipeline.computation("url_downloader")` decorator registers `UrlDownloadFunction` under the computation ID from the spec. The class holds the message and timer callbacks.

{% code '/yt/yt/flow/examples/python/url_downloader/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
