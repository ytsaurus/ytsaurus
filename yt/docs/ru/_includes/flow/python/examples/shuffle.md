# Shuffle в {{product-name}} Flow (Python)

[Пайплайн](../../../../flow/concepts/glossary.md#pipeline) Shuffle разбирает события в формате JSON, последовательно распределяет их по четырём ключам и сохраняет во внешнем [стейте](../../../../flow/concepts/glossary.md#state) количество полученных [сообщений](../../../../flow/concepts/glossary.md#message) для каждого `value`.

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/shuffle)

## Структура {#structure} {#struktura} {#klyuchevye-patterny}

1. Функция `map_event` обрабатывает сообщения из очереди в [source](../../../../flow/concepts/glossary.md#source)-компьютейшене `reader`, зарегистрированном с `source=True`. Она читает JSON из `message.payload["data"]` и передаёт словарь в `output.emit()`, чтобы записать типизированное сообщение в [стрим](../../../../flow/concepts/glossary.md#stream-and-computation) `event`.
1. Четыре компьютейшена из спеки передают сообщения дальше, последовательно распределяя их по `key_a`, `key_b`, `key_c` и `key_d`. Сообщения из каждого промежуточного стрима также поступают в `reducer`, поэтому одно входное событие увеличивает счётчик на четыре.
1. Функция `reduce_event` обрабатывает сообщения в компьютейшене `reducer`, ключ которого в спеке задан полем `value`. Она читает `count` из строки внешнего стейта, используя ноль по умолчанию, затем увеличивает это поле через `state.update()`. Остальные колонки сохраняют свои значения.

## `__main__.py` {#pipeline-code} {#__main__py} {#event_mapperpy} {#event_reducerpy}

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_example' lang='python' %}


