# Wait Click Join в {{product-name}} Flow (Python)

Пример объединяет события из стримов `hit` и `action` по ключу `(hit_id, hit_time)`. Компьютейшен `join` хранит данные во внешнем стейте и формирует результат по таймеру. Это Python-версия [примера на C++](../../../../flow/cpp/examples/wait_click_join.md).

[Исходный код]({{source-root}}/yt/yt/flow/examples/python/wait_click_join)

## Сбор данных и таймер {#structure} {#struktura} {#join_process_functionpy} {#__main__py} {#on_message}

Декоратор `@pipeline.computation("join")` регистрирует класс `JoinProcessFunction` с методами `on_message()` и `on_timer()`.

Метод `on_message()` читает из спеки параметр `wait_for_actions` и прибавляет его к `hit_time`, чтобы определить конец окна. Метод пропускает сообщения с временем события на границе окна или позже, а также сообщения с временем события меньше минимальной входной вотермарки. [Подробнее о вотермарках](../../../../flow/concepts/glossary.md#timestamps-and-watermarks).

Принятые сообщения обновляют отдельные поля строки внешнего стейта `/join-state` с помощью `state.update()`. Метод `output.add_timer(max_time, hit_time)` назначает таймер на конец окна с меткой времени исходного события `hit_time`.

{% code '/yt/yt/flow/examples/python/wait_click_join/__main__.py' lang='python' lines='[BEGIN join]-[END join]' keep-indents %}

## Результат по таймеру {#on_timer} {#key-patterns} {#klyuchevye-patterny}

Когда таймер срабатывает, `on_timer()` читает строку внешнего стейта по ключу таймера. Если сохранены данные из `hit` и ненулевое время показа, метод отправляет результат в `joined_action` через `output.emit()`. Значения `is_click` и `click_time` зависят от того, поступило ли действие с ненулевым временем клика. Метод очищает стейт для ключа независимо от наличия результата.

{% code '/yt/yt/flow/examples/python/wait_click_join/__main__.py' lang='python' lines='[BEGIN on_timer]-[END on_timer]' keep-indents %}
