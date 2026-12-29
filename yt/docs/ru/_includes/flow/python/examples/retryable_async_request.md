# Retryable Async Request в {{product-name}} Flow (Python)

Пример дополняет [Async Request](../../../../flow/python/examples/async_request.md) повторными попытками по [таймеру](../../../../flow/concepts/glossary.md#timer). Функция `keep_state` по-прежнему отправляет запросы из `event` в `request` и суммирует длину из ответов во внешнем стейте.

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/retryable_async_request)

## Повторные попытки {#structure} {#struktura} {#key-patterns} {#klyuchevye-patterny}

1. Метод `RequestProcessorFunction.on_message()` читает запрос и выполняет первую попытку. Функция `_is_request_successful()` имитирует сбой по идентификатору запроса и числу неудачных попыток.
1. При неудаче обработчик увеличивает `failed_attempts`, сохраняет запрос во внутреннем стейте `request-state` и назначает таймер на пять секунд вперёд. Метод `on_timer()` читает сохранённые данные и повторяет попытку. Симуляция даёт успешный результат не позднее третьей попытки.
1. При успехе обработчик отправляет результат в стрим `response` с помощью `output.emit()` и очищает стейт. Если таймер сработает после очистки, `on_timer()` пропустит повтор.

## Код пайплайна {#pipeline-code} {#__main__py} {#state_keeper_functionpy} {#request_processor_functionpy}

Оба обработчика регистрируются в одном цикле с помощью `pipeline.add()`. Этот способ подходит, если идентификаторы компьютейшенов и соответствующие обработчики уже собраны в последовательность. В примере она связывает обычную функцию `keep_state` с `state` и класс с двумя методами обратного вызова с `processor`.

{% code '/yt/yt/flow/examples/python/retryable_async_request/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
