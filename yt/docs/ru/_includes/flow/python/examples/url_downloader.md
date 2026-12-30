# URL Downloader в {{product-name}} Flow (Python)

Пример показывает, как накапливать URL по хосту и обрабатывать их по [таймеру](../../../../flow/concepts/glossary.md#timer). Обработка имитирует загрузку, вычисляя длину URL и число цифр в нём.

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/url_downloader)

## Накопление и обработка URL {#structure} {#struktura} {#key-patterns} {#klyuchevye-patterny}

1. В [спеке пайплайна](../../../../flow/concepts/glossary.md#spec-and-dynamic-spec) `group_by_schema` группирует сообщения стрима `urls` по хосту.
1. Метод `UrlDownloadFunction.on_message()` добавляет URL в список `pending_urls` во внутреннем YSON-стейте `host-state`. Список изменяется на месте. Для каждого входного сообщения метод назначает таймер на пять секунд вперёд.
1. Когда таймер срабатывает, `on_timer()` проходит по накопленному списку по порядку и публикует результаты в стрим `processed_urls` через `output.emit()`. Затем метод очищает стейт. Если список пуст, обработчик завершает работу без выходных сообщений.

## Код пайплайна {#pipeline-code} {#__main__py} {#url_download_functionpy}

Декоратор `@pipeline.computation("url_downloader")` связывает идентификатор из спеки с классом `UrlDownloadFunction`. В классе собраны методы обработки сообщений и таймеров.

{% code '/yt/yt/flow/examples/python/url_downloader/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
