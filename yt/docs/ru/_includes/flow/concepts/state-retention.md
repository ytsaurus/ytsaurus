# Как настроить срок хранения состояния с помощью визитов

Допустим, вы хотите удалить состояние пользователя, если от него семь дней нет событий. [Визитор](../../../flow/concepts/key_visitor.md) найдёт подходящие ключи, даже если новых сообщений по ним больше не будет. Решение об удалении принимает обработчик визита.

В примере используется уже подключённое [внешнее состояние](../../../flow/concepts/stateful.md#external-state) `/user-state` с правом записи. В параметре `timestamp` его менеджера укажите колонку с временем последнего события и единицы хранения. Визитор и обработчик должны читать одну и ту же метку.

## Храните время последнего события {#timestamp}

При обработке сообщения обновляйте метку, только если время события больше сохранённой метки. Тогда запоздалое событие не сократит срок хранения состояния.

Методы чтения и записи метки работают с целыми секундами Unix. Flow переводит время в единицы, заданные в `format`, и обратно.

{% list tabs group=interface %}

- C++

  В `ProcessMessage` используйте клиент состояния `State_`.

  ```cpp
  auto state = State_.GetState(message);
  if (message->EventTimestamp > state.GetTimestamp()) {
      state.SetTimestamp(message->EventTimestamp);
  }
  ```

- Python

  ```python
  state = ctx.external_state("/user-state", message)
  if message.event_timestamp > state.get_timestamp():
      state.set_timestamp(message.event_timestamp)
  ```

- Go

  ```go
  state, err := flow.OpenExternalState(rt, "/user-state", message)
  if err != nil {
      return err
  }
  timestamp, err := state.GetTimestamp()
  if err != nil {
      return err
  }
  if message.EventTimestamp > timestamp {
      return state.SetTimestamp(message.EventTimestamp)
  }
  return nil
  ```

- Java

  ```java
  var state = ctx.getState(StateDescriptors.external("/user-state"), message);
  if (Long.compareUnsigned(message.getEventTimestamp(), state.getTimestamp()) > 0) {
      state.setTimestamp(message.getEventTimestamp());
  }
  ```

- Kotlin

  ```kotlin
  val state = ctx.getState(StateDescriptors.external("/user-state"), message)
  if (message.eventTimestamp.toULong() > state.getTimestamp().toULong()) {
      state.setTimestamp(message.eventTimestamp)
  }
  ```

{% endlist %}

## Задайте срок хранения {#configure-retention}

В статическую спецификацию компьютейшена добавьте поток визитов `gc`. Параметр `delay` задаёт срок хранения.

```yson
key_visitor_streams = {
    gc = {
        external_names = ["/user-state"];
        time_filter = {delay = "7d";};
    };
};
```

В [динамической спецификации](../../../flow/concepts/key_visitor.md#dynamic-params) задайте целевое время полного обхода `period`. По умолчанию это одни сутки. Если срок хранения истёк сразу после проверки ключа, визитор вернётся к нему при следующем обходе. Фактическое время удаления зависит и от скорости обхода, и от того, когда обработчик получит визит.

```yson
key_visitor_streams = {
    gc = {period = "1d";};
};
```

## Обработайте визит {#handle-visit}

Визитор передаёт в визите порог, который использовал при отборе ключа. Прочитайте состояние ещё раз. Если после обхода пришло новое событие и метка стала больше порога, сохраните состояние. Если метка больше нуля и не превышает порог, состояние можно удалить.

Если строки нет или все её неключевые колонки равны `null`, обработчик ничего не записывает. Так визит не восстановит уже удалённое состояние.

Если в строке есть данные, но при чтении метки обработчик получил ноль, он записывает в колонку системное время создания визита и пропускает удаление. Это правило действует и для метки со значением `null`.

{% list tabs group=interface %}

- C++

  В `ProcessVisit` используйте тот же клиент состояния, что и в `ProcessMessage`.

  ```cpp
  if (!visit->TimestampUpperBound) {
      return;
  }
  auto state = State_.GetState(visit->Key);
  if (state.IsEmpty()) {
      return;
  }
  auto timestamp = state.GetTimestamp();
  if (timestamp == ZeroSystemTimestamp) {
      state.SetTimestamp(visit->SystemTimestamp);
  } else if (timestamp <= *visit->TimestampUpperBound) {
      state.Clear();
  }
  ```

- Python

  В `on_visit` проверьте, есть ли в состоянии заполненные поля.

  ```python
  bound = visit.timestamp_upper_bound
  if bound is None:
      return
  state = ctx.external_state("/user-state", visit)
  if not state.keys():
      return
  timestamp = state.get_timestamp()
  if timestamp == 0:
      state.set_timestamp(visit.system_timestamp)
  elif timestamp <= bound:
      state.clear()
  ```

- Go

  В `OnVisit` используйте `Columns()`, чтобы проверить, есть ли в строке значения, отличные от `null`.

  ```go
  bound := visit.TimestampUpperBound
  if bound == nil {
      return nil
  }
  state, err := flow.OpenExternalState(rt, "/user-state", visit)
  if err != nil {
      return err
  }
  timestamp, err := state.GetTimestamp()
  if err != nil {
      return err
  }
  if timestamp == 0 {
      if row, ok := state.Get(); !ok || len(row.Columns()) == 0 {
          return nil
      }
      return state.SetTimestamp(visit.SystemTimestamp)
  }
  if timestamp <= *bound {
      return state.Clear()
  }
  return nil
  ```

- Java

  В `onVisit` сравнивайте метки как беззнаковые числа.

  ```java
  Long bound = visit.getTimestampUpperBound();
  if (bound == null) {
      return;
  }
  var state = ctx.getState(StateDescriptors.external("/user-state"), visit);
  long timestamp = state.getTimestamp();
  if (timestamp == 0) {
      var payload = state.get();
      if (payload != null && payload.getRow().getValues().stream().anyMatch(cell -> cell.getValue() != null)) {
          state.setTimestamp(visit.getSystemTimestamp());
      }
  } else if (Long.compareUnsigned(timestamp, bound) <= 0) {
      state.clear();
  }
  ```

- Kotlin

  В `onVisit` преобразуйте метки в `ULong` перед сравнением.

  ```kotlin
  val bound = visit.timestampUpperBound ?: return
  val state = ctx.getState(StateDescriptors.external("/user-state"), visit)
  val timestamp = state.getTimestamp()
  if (timestamp == 0L) {
      val payload = state.get() ?: return
      if (payload.row.values.any { it.value != null }) {
          state.setTimestamp(visit.systemTimestamp)
      }
  } else if (timestamp.toULong() <= bound.toULong()) {
      state.clear()
  }
  ```

{% endlist %}

## Как выбрать источник времени {#time-source}

По умолчанию визитор вычитает `delay` из [вотермарка времени событий](../../../flow/concepts/watermarks.md) по всем входным потокам и потокам источников компьютейшена. Если вотермарк остановился, порог тоже не меняется. Чтобы учитывать только часть потоков, укажите их в `time_filter.streams`.

Чтобы отсчитывать семь суток по часам, задайте `time_filter = {time_type = "current_time"; delay = "7d";}`. Визитор вычтет семь суток из текущего времени, даже если события перестали поступать. Если у компьютейшена есть [только поток визитов](../../../flow/concepts/key_visitor.md#key-visitor-only), укажите также `finite = %false` в динамических параметрах потока `gc`, чтобы обходы продолжались после первого прохода.
