# Срок хранения стейта

Компьютейшен хранит [внешний стейт](../../../flow/concepts/stateful.md#external-state) `/user-state` для каждого пользователя. Разберём, как удалять стейт через семь дней после последнего события, даже если новых сообщений по ключу больше не будет.

Для этого настроим [key-visitor-стрим](../../../flow/concepts/key_visitor.md). Визитор периодически обходит таблицу стейта и отбирает ключи по времени последнего события. По каждому из этих ключей process function получает визит и решает, нужно ли очистить стейт.

## Время последнего события {#timestamp}

Для этого примера нужен стейт с доступом на чтение и запись. В [параметре `timestamp`](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TExternalStateTimestampSpec) менеджера стейта укажите имя неключевой колонки (`column`) и единицы измерения времени (`format`).

Визитор и аксессор стейта используют одну и ту же колонку. `GetTimestamp()` читает её значение, а `SetTimestamp()` записывает новое. При чтении Flow переводит время в целые секунды Unix, при записи — в единицы, заданные в `format`.

Сообщения могут приходить не по порядку. Чтобы запоздавшее сообщение не сократило срок хранения стейта, сохраняйте максимальный `EventTimestamp` по ключу.

{% list tabs group=interface %}

- C++

  В `ProcessMessage` используйте клиент стейта `State_`.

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

## Настройка key-visitor-стрима {#configure-retention}

В статическую спеку компьютейшена добавьте key-visitor-стрим `gc`. В `external_names` укажите имя стейта, а в `time_filter.delay` — срок хранения. По умолчанию визитор отсчитывает его по [времени событий](#time-source).

```yson
key_visitor_streams = {
    gc = {
        external_names = ["/user-state"];
        time_filter = {delay = "7d";};
    };
};
```

Параметр `period` в [динамической спеке](../../../flow/concepts/key_visitor.md#dynamic-params) задаёт целевую длительность раунда обхода. В примере оставим значение по умолчанию — одни сутки.

```yson
key_visitor_streams = {
    gc = {period = "1d";};
};
```

Если срок хранения истёк сразу после проверки ключа, визитор вернётся к нему только в следующем раунде. Поэтому стейт может храниться дольше семи дней. Задержка зависит от скорости обхода и обработки визитов.

## Обработка визита {#handle-visit}

Визитор передаёт в поле `TimestampUpperBound` порог, по которому отобрал ключ. Пусть вотермарк достиг полудня 10 мая. При `delay = "7d"` визитор выберет ключи, по которым последнее событие произошло не позднее полудня 3 мая.

За время между отбором ключа и обработкой визита компьютейшен мог уже обновить стейт по сообщению за 5 мая. Удалять такой стейт ещё рано. Поэтому в обработчике визита прочитайте стейт заново и сравните время последнего события с порогом из визита.

- Если `TimestampUpperBound` не задан, пропустите визит.
- Если строки нет или все её неключевые колонки равны `null`, стейт пуст. Не вызывайте для него `SetTimestamp()`, иначе в таблице снова появится строка.
- Если стейт непустой, но `GetTimestamp()` вернул ноль, сохраните в стейте время создания визита (`SystemTimestamp`). В примере так обрабатываются и строки с `null` в колонке времени.
- Если время последнего события больше нуля и не превышает порог, очистите стейт. Более свежий стейт оставьте без изменений.

{% list tabs group=interface %}

- C++

  В `ProcessVisit` используйте тот же клиент стейта, что и в `ProcessMessage`.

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

  В `on_visit` проверьте, есть ли в стейте заполненные поля.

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

  В `onVisit` сравнивайте значения времени как беззнаковые числа.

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

  В `onVisit` преобразуйте значения времени в `ULong` перед сравнением.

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

## Выбор шкалы времени {#time-source}

По умолчанию визитор берёт минимальный [`EventWatermark`](../../../flow/concepts/watermarks.md#event-watermark) по всем входным и source-стримам компьютейшена и вычитает из него `delay`. Пока вотермарк не продвигается, порог остаётся прежним. Чтобы учитывать только часть стримов, перечислите их в `time_filter.streams`.

Чтобы срок хранения истекал, даже когда сообщения перестали поступать, задайте `time_filter = {time_type = "current_time"; delay = "7d";}`. В этом случае визитор вычитает семь дней из текущего времени.

Если у компьютейшена есть [только key-visitor-стрим](../../../flow/concepts/key_visitor.md#key-visitor-only), укажите `finite = %false` в динамической спеке стрима `gc`. Иначе визитор завершит работу после первого полного обхода.
