# Флаг distribute в {{product-name}} Flow (Python)

Флаг `distribute` — это per-message-флаг, задаваемый при добавлении выходного [сообщения](../../../flow/concepts/glossary.md#message) в [SourceComputation](../../../flow/python/computation.md#sourcecomputation). Он управляет тем, будет ли сообщение опубликовано дальше по графу обработки.

Флаг `distribute` обеспечивает:

- Корректную оценку [watermark](../../../flow/concepts/watermarks.md): сообщения с `distribute=False` всё равно учитываются генератором watermark (в отличие от фильтрации в `on_message`, которая может нарушить watermark).
- Присвоение детерминированных идентификаторов сообщениям.

{% note warning %}

Чтобы отфильтровать сообщение в `SourceComputation`, не пропускайте его в `on_message` — вместо этого эмитьте его с `distribute=False`. Так сообщение не будет опубликовано дальше, но останется учтённым при оценке watermark.

{% endnote %}

## Когда использовать distribute=False

Флаг `distribute=False` следует использовать, когда:

- Необходимо отфильтровать часть выходных сообщений на этапе source-компьютейшена.
- Важна корректная оценка watermark.

Если флаг не задан, он по умолчанию равен `True`, и сообщение публикуется дальше.

## Использование {#usage}

Передайте `distribute=False` в обработчике источника для выходного сообщения, которое хотите отфильтровать. Например, если обработчик определил, что сообщение повторяется, отправьте его в выходной стрим с этим флагом.

```python
output.emit("hits", {"data": message.payload.get_raw("data")}, distribute=False)
```

Генератор вотермарка учтёт это сообщение. Для публикации используйте значение по умолчанию `distribute=True`. Если вы уже построили `Message` с помощью builder, передайте тот же флаг в `output.add_message(message, distribute=False)`.

## Регистрация source-компьютейшена {#registration}

Укажите `source=True` при регистрации функции декоратором или через `pipeline.add(...)`. В примере [Shuffle](../../../flow/python/examples/shuffle.md) источник публикует каждое разобранное событие.

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_reader' lang='python' %}

## См. также

- [Computation (Python)](../../../flow/python/computation.md)
- [Watermarks](../../../flow/concepts/watermarks.md)
- [Флаг distribute (Java)](../../../flow/java/distribute.md)
{% if audience == "internal" %}- [Пример lb_wait_click_join](../../../flow/python/examples/lb_wait_click_join.md){% endif %}
