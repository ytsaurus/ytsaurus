# Работа со стейтами в {{product-name}} Flow (Python)

{% note info %}

Данная страница описывает Python API для работы со стейтами. Общие концепции стейтов описаны в разделе [Stateful-вычисления](../../../flow/concepts/stateful.md).

{% endnote %}

## Чтение полей сообщения {#payload}

`Payload` сообщения позволяет обратиться к полю по имени колонки. Доступ через квадратные скобки декодирует текст как UTF-8 и вызывает `KeyError`, если поле отсутствует или равно NULL. Для двоичных данных используйте `get_raw()`. Метод возвращает сохранённое значение без декодирования или `None`, если поле отсутствует или равно NULL.

```python
payload = message.payload
word = payload["word"]
data = payload.get_raw("data")
```

`payload.as_mapping()` возвращает представление только для чтения с тем же декодированием, что и при доступе через квадратные скобки. Представление пропускает отсутствующие колонки и колонки со значением NULL и поддерживает `view.get(name, default)`. Второй аргумент `payload.get(name, value_type)` задаёт тип. Например, `str` декодирует байты как UTF-8.

## YSON State {#yson-state}

Самый простой способ работы со стейтом -- YSON-формат. Стейт хранится как словарь Python, автоматически сериализуемый в YSON:

```python
state = ctx.state("state-name", message)
```

Возвращает `YsonStateAccessor` с методами:
- `get()` -- получить текущее значение (`dict` или `None`).
- `set(dict)` -- сохранить значение.
- `clear()` -- удалить стейт.
- `get_or_default(dict)` -- получить текущее значение или вернуть значение по умолчанию.

Пример из [WordCount](../../../flow/python/examples/wordcount.md):

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

Здесь стейт привязан к ключу сообщения (определяемому через `group_by_schema` в [спеке](../../../flow/concepts/glossary.md#spec-and-dynamic-spec)). Для каждого уникального ключа хранится свой независимый стейт. SDK сохраняет изменения словаря в конце батча.

## Raw State {#raw-state}

Для хранения стейта в виде сырых байтов:

```python
state = ctx.raw_state("state-name", message)
```

Возвращает `RawStateAccessor` с методами:
- `get()` -- получить значение (`bytes` или `None`).
- `set(bytes)` -- сохранить значение.
- `clear()` -- удалить стейт.
- `get_or_default(bytes)` -- получить значение или вернуть значение по умолчанию.

## Proto State {#proto-state}

Для хранения стейта в виде Protobuf-сообщения:

```python
state_accessor = ctx.proto_state("state-name", message, TJoinState)
```

Возвращает `ProtoStateAccessor` с методами:
- `get()` -- десериализовать и вернуть Protobuf-объект (или `None`).
- `set(proto_message)` -- сериализовать и сохранить.
- `clear()` -- удалить стейт.
- `get_or_default(default=None)` -- получить значение или вернуть default. Если default не указан, возвращает пустой экземпляр Proto-класса.

{% if audience == "internal" %}

Пример из [Logbroker WaitClickJoin](../../../flow/python/examples/lb_wait_click_join.md) — `JoinFunction.on_message`. Класс `TJoinState` импортируется из общего для Java и Python proto-модуля `yt.yt.flow.yandex.extensions.logbroker.examples.java.lb_wait_click_join.proto.message_pb2`:

{% code '/yt/yt/flow/yandex/extensions/logbroker/examples/python/lb_wait_click_join/__main__.py' lang='python' lines='[BEGIN on_message]-[END on_message]' keep-indents %}

{% endif %}

## External State {#external-state}

Внешний стейт в формате строк таблицы работает как Payload и предоставляет dict-like доступ к полям:

```python
state = ctx.external_state("/state-name", message)
```

Имя стейта обязательно начинается с `/` и должно совпадать с ключом в `external_state_managers` статической спеки. Вызов `ctx.external_state("state-name", message)` (без ведущего `/`) бросит `ValueError`.

Возвращает `ExternalStateAccessor`, который одновременно является `Payload`:
- `state.get("field")` -- чтение поля.
- `state["field"]` -- dict-like чтение поля.
- `state.update(...)` — обновить указанные колонки, сохранив остальные.
- `state.to_builder()` -- получить `PayloadBuilder` с текущими значениями.
- `state.set(payload)` -- сохранить новое значение (принимает Payload от `builder.finish()`).
- `state.clear()` -- удалить стейт.

Пример из [Shuffle](../../../flow/python/examples/shuffle.md) (`reduce_event`):

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_reducer' lang='python' %}

`reduce_event` читает текущий счётчик, подставляет ноль при его отсутствии и сохраняет увеличенное значение через `state.update(...)`. Остальные колонки сохраняются. Чтобы явно подготовить новую строку, вызовите `state.to_builder()`, задайте нужные поля и передайте `builder.finish()` в `state.set()`.

Для внешнего protobuf-стейта используйте `ctx.proto_external_state(name, message_or_timer, proto_class)`. Метод `get()` возвращает независимый снапшот сообщения или `None`, а `get_or_default()` — снапшот или новое пустое сообщение без создания стейта. Сохраняйте изменения явно через `set(value)`; `clear()` сбрасывает стейт. Нужны менеджер с поддержкой protobuf и соответствующий класс сообщения. Выбор аксессора не меняет формат строкового менеджера. Условия использования, доступность и ошибки описаны в разделе [Внешний стейт в формате protobuf](../../../flow/python/external-state.md#proto-external-state).

Для присоединения данных только на чтение используйте `ctx.joined_external_state(...)` для строк таблицы или `ctx.joined_proto_external_state(...)` для protobuf. Оба аксессора запрещают `set()` и `clear()` с ошибкой `ReadOnlyExternalStateError`; объявите joiner в `external_state_joiners`.

## Стейт в таймерах {#state-in-timers}

API для работы со стейтом в обработчике таймеров идентичен -- вместо `message` передаётся объект `timer`:

```python
def on_timer(self, timer, output, ctx):
    state = ctx.external_state("/join-state", timer)
    # Чтение стейта
    show_time = state.get("show_time")
    hit_payload = state.get("hit_payload")
    # Очистка стейта после обработки
    state.clear()
```

Пример из [WaitClickJoin](../../../flow/python/examples/wait_click_join.md) (JoinProcessFunction):

{% code '/yt/yt/flow/examples/python/wait_click_join/__main__.py' lang='python' lines='[BEGIN on_timer]-[END on_timer]' keep-indents %}

## Привязка стейта к ключу {#group-by-schema}

В `TTransformCompanionComputation` стейт привязывается к [ключу](../../../flow/concepts/glossary.md#key) сообщения, определяемому через `group_by_schema` в спеке компьютейшена. Все сообщения с одинаковым ключом разделяют один стейт.

В `TTransformOrderedSourceCompanionComputation` поле `group_by_schema` не поддерживается. Ключом внутреннего стейта служит ключ партиции источника, поэтому все сообщения одной партиции разделяют стейт. Подробнее о выборе класса для SourceComputation см. в разделе [Computation (Python)](../../../flow/python/computation.md#sourcecomputation).

Подробнее о конфигурации ключей см. [Stateful-вычисления](../../../flow/concepts/stateful.md).

## Конфигурация стейтов в спеке {#spec-configuration}

Внутренние стейты (YSON, Raw, Proto) должны быть объявлены в параметрах [компьютейшена](../../../flow/concepts/glossary.md#stream-and-computation) в секции `internal_states`. Имя стейта в коде (первый аргумент `ctx.state(...)`) должно совпадать с именем, объявленным в спеке.

Внешние стейты настраиваются через `external_state_managers` в спеке компьютейшена или через `external_state_joiners` для присоединения только на чтение. Ключ (например, `"/shuffle-state"`) задаёт имя стейта и должен начинаться с `/`. Для строкового стейта укажите `"NYT::NFlow::TSimpleExternalStateManager"` в `external_state_manager_class_name`; схема этого стейта описывает доступные колонки. Внешнему protobuf-стейту нужны совместимая реализация и protobuf-дескриптор. См. [конфигурацию строкового стейта](../../../flow/python/external-state.md#static-spec), [условия использования protobuf-стейта](../../../flow/python/external-state.md#proto-external-state) и [C++ документацию](../../../flow/cpp/state.md#external-state).

## См. также {#see-also}

- [Stateful processing (концепция)](../../../flow/concepts/stateful.md)
- [Computation (Python)](../../../flow/python/computation.md)
- [Быстрый старт (Python)](../../../flow/python/getting-started.md)
