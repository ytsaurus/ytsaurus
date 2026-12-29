# Async Request в {{product-name}} Flow (Python)

Пример показывает, как отправлять запросы из одного компьютейшена в другой и накапливать результаты по ключу. Это Python-версия [примера на C++](../../../../flow/cpp/examples/async_request.md).

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/async_request)

## Обработка запросов {#structure} {#struktura}

1. Компьютейшен `state` получает событие из стрима `event` и отправляет запрос в стрим `request`. Функция `keep_state` генерирует случайный 64-битный `request_id`. Этот идентификатор связывает запрос с ответом.
1. Компьютейшен `processor` получает запрос. Функция `process_request` вычисляет длину строки и отправляет её вместе с ключом и идентификатором в стрим `response`. Для этого вычисления достаточно данных запроса.
1. Когда ответ возвращается в `state`, функция `keep_state` прибавляет длину к `total_length` во внешнем стейте `/state` для ключа сообщения. Метод `state.update()` обновляет поле строки внешнего стейта.

## Код пайплайна {#pipeline-code} {#__main__py} {#state_keeper_functionpy} {#request_processor_functionpy} {#klyuchevye-patterny} {#key-patterns}

Декораторы `@pipeline.computation("state")` и `@pipeline.computation("processor")` регистрируют обычные функции. Идентификаторы компьютейшенов и связи между стримами заданы в [спеке пайплайна](../../../../flow/concepts/glossary.md#spec-and-dynamic-spec).

{% code '/yt/yt/flow/examples/python/async_request/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
