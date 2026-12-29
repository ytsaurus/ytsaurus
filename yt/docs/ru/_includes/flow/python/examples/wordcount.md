# Word Count в {{product-name}} Flow (Python)

Простейший пример stateful-[пайплайна](../../../../flow/concepts/glossary.md#pipeline) на Python: подсчёт количества вхождений каждого слова с использованием внутреннего YSON-[стейта](../../../../flow/concepts/glossary.md#state).

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/word_count)

## Структура

Пайплайн состоит из одного transform-[компьютейшена](../../../../flow/concepts/glossary.md#stream-and-computation) `mapper`, который читает слова из входного [стрима](../../../../flow/concepts/glossary.md#stream-and-computation) и обновляет счётчик в стейте.

## `__main__.py` {#__main__py} {#word_count_mapperpy}

Декоратор `@pipeline.computation("mapper")` регистрирует функцию `word_count_mapper` под идентификатором компьютейшена из спеки.

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

## Ключевые паттерны

1. `group_by_schema` компьютейшена группирует сообщения по `word`.
2. `ctx.state("word-state", message)` выбирает YSON-стейт для этого ключа. Для первого сообщения счётчик начинается с нуля.
3. Обработчик увеличивает `count` на месте. SDK сохраняет изменённый словарь в конце батча.

[Юнит-тест Word Count](../../../../flow/python/testing.md#word-count-harness) импортирует этот обработчик и проверяет счётчик с помощью `ComputationHarness`.
