## Java SDK


Пакеты SDK опубликованы в [Maven Central](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client).




**Релизы:**

{% cut "**1.2.18**" %}

**Дата релиза:** 2026-12-03


**Страница релиза:** [1.2.18](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.18)


**Maven Central:** [1.2.18](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.18)


#### Возможности:
- Добавлены временные метки барьеров таблетов в `getTabletInfos`: `TabletInfo.getBarrierTimestamp()` [fbc31ea5a24d97eb9030ca68408ea7885851cbde]
- Добавлена поддержка параметров прогресса Query Tracker в `GetQuery`: `GetQuery.Builder.setProgressOptions` [d7e3b8eb27f7227d43afc1634412f60eb70a21c3]
- Добавлены дайджесты столбцов HyperLogLog: `ColumnarStatistics.getColumnHyperLogLogDigests()` и `HyperLogLogDigest` [0183c80660c5e3b89909e37dcf7d251417856287]
- Добавлен `getColumnarStatistics` с весами данных и минимальными и максимальными значениями для каждого столбца [a9596c94995d5f36ff591eba42b69b74b1fb76e3]
- В `ReshardTable` добавлен параметр `setCumulativeDataWeights` [7cbe51b5495d705c6ae6473d9a9d295d5c6b74c3]
- В `RpcRequestDescriptor` добавлены адрес RPC-прокси и идентификатор исходного запроса [418efa1ff0cdcf27a87a4c2f4e8c95fd05f6a61a]
- Таблицы в Arrow теперь читаются через универсальный формат наборов строк `Format.arrow()` вместо `RF_ARROW` [e5335aed35140a27731b25266786156bcb77db41]
- SDK теперь собирается с JDK 21; опубликованные артефакты остаются совместимыми с Java 11 [76dd5ff6ba661c731ab8f9517da01727a5e870ab]
- Добавлена поддержка доступа к YTsaurus через прямой прокси HTTP CONNECT: `ClientBuilder.setHttpConnectProxy(host, port)` направляет через прокси как обнаружение HTTP-прокси, так и RPC-трафик [c3198b2e6d29bf860a3942da1b0ff414f5b599b4]

#### Исправления:
- Исправлена утечка потока обнаружения HTTP-прокси при закрытии `YTsaurusClient`: в Java 21 и более поздних версиях поток останавливается при закрытии, а в Java 11–20 — после удаления клиента сборщиком мусора [0a66f47a98179fc9de82c4a68482bab25b1336d3]
- Средство записи таблиц с `needRetries` теперь повторно отправляет неудачные пакеты согласно собственной политике (до 10 попыток), а не `RetryPolicy` из `RpcOptions` [8923d9e62ba50dea80cd9a012baa1794e5c18813]
- Исправлено сравнение составных значений на равенство в `UnversionedValue` [64d040b59d0b6953e888ecfba971f88df2e306cc]
- По умолчанию в операциях для Focal используется канонический путь базового слоя Porto без расширения `app_latest` [16f2e76ec5a655443366d93edc6a21f78cf4d602]
- В `RichYPath` добавлена поддержка путей `&#<id>` [f17ad9b1412893e8230a7b3cafb9f2bf00bf024b]
- Исправлено сжатие shuffle: теперь кодек задаётся один раз с помощью `StartShuffle.Builder.setCodec`; push-based shuffle приводил к повреждению данных при чтении, если кодеки чтения и записи различались, а pull-based shuffle игнорировал сжатие [d02ecae3e533bc7a58f3de445f17730aca80a866]
- Максимальная точность десятичных чисел увеличена с 35 до 76; `Decimal.binaryToText` теперь выбрасывает исключение, если длина двоичного представления не соответствует точности [9f61f1be62c831a52939509afae8dba0ff36177c]
- Несовместимое изменение: конфигурации чтения и записи shuffle теперь задаются один раз с помощью `StartShuffle.Builder.setConfig`, который принимает всю конфигурацию shuffle и заменяет `setPushConfig` (прежняя push-конфигурация перемещена в ключ `push`); `setConfig` удалён из `CreateShuffleReader` и `CreateShuffleWriter`. Чтение shuffle теперь выполняется в категории нагрузки `user_batch` вместо `idle` [6aee6745e5c601d4b3b7df18dd4708fa9a0940d7]
- Исправлены гонки в средствах чтения таблиц, партиций и потоков shuffle [1c33b92a5eed5066826711b4ded9e4fc9b6997d4]


{% endcut %}


{% cut "**1.2.17**" %}

**Дата релиза:** 2026-07-30


**Страница релиза:** [1.2.17](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.17)


**Maven Central:** [1.2.17](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.17)


#### Возможности:
- Запросы `DirectYTsaurusClient` повторяются в соответствии с `RetryPolicy`, настроенной в `RpcOptions` [ee088b1a3638d4a5fbac3f639dc7c09c6d068d06]
- Добавлена поддержка `diskRequest` в `CommandSpec`, `MapperSpec` и `ReducerSpec` [00ea7fe0dc346a7180c949b801dad6d83f6714f3]
- Добавлена поддержка `UnregisterQueueConsumer` [ce1ba0db13680be6bd9992af8c7a096d44488c42]
- Добавлена поддержка API push-based shuffle: `setUsePushBasedShuffle` и `setSchema` в `StartShuffle` [ad2c6fde1ee188486068fe4a69a379189128c688]
- В `StartShuffle` добавлена опция `pushConfig` [4f334f912cfc1c685c552835da64640db126ff3e]
- Добавлена поддержка предварительных транзакций в `CommitTransaction` [b066ec2b7323a4e5deb7b4aaf64e96119f9814da]
- В `CypressNodeType` добавлены `QUEUE_CONSUMER` и `QUEUE_PRODUCER` [a024c95be7715d9ddaa18cac5928180d49dc41fa]

#### Исправления:
- Исправлено игнорирование тайм-аута отдельного запроса в `FailoverRpcExecutor`; теперь `RpcOptions.globalTimeout` используется по умолчанию, но запрос может переопределить это значение [b099c481764411645ed1aa75945c70a5e259fa85]
- Исправлено изменение исходной схемы при использовании `TableSchema.toBuilder()` [700962be850e6822345eb7fae54a6c0cf97255d0]
- Ускорена сериализация `String` в `YsonBinaryWriter` за счёт отказа от копирования массива байтов для каждой строки [e19476ee14816744efc6949761490ca9ac0dc14b]
- Исправлена возможная утечка нативной памяти в `ZlibCodec` [f836bf83ae4eb80d34475c11edd4bdfaa46d3112]

{% endcut %}



{% cut "**1.2.16**" %}

**Дата релиза:** 2026-05-25


**Страница релиза:** [1.2.16](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.16)


**Maven Central:** [1.2.16](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.16)


#### Новые возможности:
- Перенесены `YTreeSerializers` в модуль `ytsaurus-client-core` [55bf34b0a413399870c1c576fb634a04ed87b38b]
- Добавлен фильтр атрибутов в `GetJob` [05667697aa625b51df7055d9f737354d98b5055a]
- Приведены `Tuple` и `Variant` к типу `COMPOSITE` для typeV3 [9fd9d56162bb039ede5e1722ed2980a8bbcb92f9]

{% endcut %}


{% cut "**1.2.15**" %}

**Дата релиза:** 2026-04-29


**Страница релиза:** [1.2.15](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.15)


**Maven Central:** [1.2.15](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.15)


#### Новые возможности:
- Добавлена поддержка `AttachTransaction` [30d8fa3bd2fd17ca2277517f2928dec06da15199]
- Реализован `SuppressableAccessTrackingOptions` [45cea080eace9c29a05fe693166abc9250d8f5b1]
- Добавлена поддержка параметра размера сжатых данных в методе `PartitionTables` [212229494209279cdea52254cc1af67369ff08f2]

#### Исправления:
- Исправлен NPE в потоковой записи, когда `onPayload` приходит до `onStartStream` [7e625a51db05eb717f010ce00b33e135de029268]

{% endcut %}


{% cut "**1.2.14**" %}

**Дата релиза:** 2026-03-25


**Страница релиза:** [1.2.14](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.14)


**Maven Central:** [1.2.14](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.14)


#### Новые возможности:
- Добавлена поддержка необязательного `expressionBuilderVersion` в `SelectRowsRequest` [1736128d2d5b83f9881112d71e5b203bdd3c65d0]
- Добавлен метод `GetCurrentUser` [b5f3560971dc1eafe530180df21d7f8eefd91d8b]
- Добавлена поддержка необязательных элементов списка в Entity из схемы таблицы [4635b29bb95c2bfe2f2b4f66fb6f6e45d8c7adb4]
- Добавлена поддержка listener для отслеживания байтов, полученных клиентом [e7c49e711236d3dcf81c27c9877f72deb17fce40]

#### Исправления:
- Исправлено накопление повторяющихся полей в `TableAttachmentProtobufReader` [3d58a41edb1bdfe62533f9ad8c253f2f992cb5ba]
- Исправлены параметры колонок `CheckPermission`, чтобы разрешить null, так как на стороне API возникала ошибка «Cannot specify columns for full_read permission check» [b87a0ade9bf289f89f91b02bb996e00fd3b90b13]
- Добавлена поддержка `MessageLite` для определения колонок `TiType` и `EntitySkiffSerializer` [2675dd884e8779457856c68870c72646533c8c18]

{% endcut %}


{% cut "**1.2.13**" %}

**Дата релиза:** 2026-02-16


**Страница релиза:** [1.2.13](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.13)


**Maven Central:** [1.2.13](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.13)


#### Новые возможности:
- Добавлена поддержка `Short` в `YTreeBuilder`.
- Добавлен `findByCode` в `YTsaurusErrorCode`.

#### Исправления:
- Исправлен размер пустого attachment (1 вместо 0).
- Оптимизировано внутреннее представление `ColumnValueType` для повышения производительности (`Map` заменён на `Array`).
- Предварительное вычисление типа колонки и типа передачи данных в `ColumnSchema`.

{% endcut %}


{% cut "**1.2.12**" %}

**Дата релиза:** 2025-12-11


**Страница релиза:** [1.2.12](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.12)


**Maven Central:** [1.2.12](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.12)


#### Новые возможности
* Добавлены методы lookupRowsV2, versionedLookupRowsV2 и multiLookupRowsV2 с поддержкой частичных результатов.
* Добавлена поддержка флага 'omit\_inaccessible\_rows' в API-вызовах read\_table и read\_table\_partition.

#### Исправления
* Агрегаты статистики запросов стали публичными.
* Обновлены версии log4j и log4j-slf4j для устранения уязвимости в log4j.

{% endcut %}


{% cut "**1.2.11**" %}

**Дата релиза:** 2025-10-23


**Страница релиза:** [1.2.11](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.11)


**Maven Central:** [1.2.11](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.11)


#### Новые возможности
* Добавлен метод `execute` в `MultiYTsaurusClient`.
* Добавлена поддержка пустого корневого элемента `YPath` для спецификации операции.
* Добавлена поддержка метода `PatchOperationSpec`.
* Добавлен API для распределённого чтения: `createTablePartitionReader`.
* Добавлен метод `PullQueue`.
* Реализован режим pretty-print для текстовой сериализации YSON.
* Добавлен API для распределённой записи: `startDistributedWriteSession`, `writeTableFragment`, `finishDistributedWriteSession`.
* Добавлена поддержка listener (`RpcClientListener`) для отслеживания байтов, отправленных клиентом.
* Добавлен флаг `sortOrder` в `ListQueries`.

#### Исправления
* Исправлен `OperationContext.getTableIndex()` при использовании `ReducerWithKey`.

{% endcut %}


{% cut "**1.2.10**" %}

**Дата релиза:** 2025-07-17


**Страница релиза:** [1.2.10](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.10)


**Maven Central:** [1.2.10](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.10)


* Добавлен `range` в `CreateShuffleReader`.
* Добавлены `writerIndex`, `overwriteExistingWriterData` в `CreateShuffleWriter`.
* Незначительные исправления и улучшения сообщений об ошибках.

{% endcut %}


{% cut "**1.2.9**" %}

**Дата релиза:** 2025-04-08


**Страница релиза:** [1.2.9](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.9)


**Maven Central:** [1.2.9](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.9)


* Добавлен `fullResult` в `QueryResult`.
* Добавлен `QueryStatistics` в `SelectRowsResult`.
* Для сложных типов в `UnversionedValue` установлен тип 'composite' вместо 'any'.
* Добавлена поддержка 'sort_by' в ReduceSpec.
* Добавлены методы API для работы с Shuffle Service.
* Добавлена поддержка повторных попыток для copy/move между ячейками.
* Добавлена поддержка дополнительных секретов в `StartQuery`.
* Добавлена повторная попытка для таймаута `YTsaurusError`.
* Устранена ошибка при атрибуте 'cluster' в путях очереди и consumer в listQueueConsumerRegistrations.

{% endcut %}


{% cut "**1.2.8**" %}

**Дата релиза:** 2025-01-23


**Страница релиза:** [1.2.8](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.8)


**Maven Central:** [1.2.8](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.8)


* Обновлён protobuf до версии 3.25.5.
* Добавлена поддержка возможности использования пользовательского `TableRowsSerializer`, передаваемого через `SerializationContext`.
* Изменён тип protobuf параметров `YPath` и `RichYPath`: `string` -> `bytes`.
* Удалена «command» из поля спецификации "started_by".

{% endcut %}


{% cut "**1.2.7**" %}

**Дата релиза:** 2024-11-25


**Страница релиза:** [1.2.7](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.7)


**Maven Central:** [1.2.7](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.7)


* Добавлен интерфейс `RequestMiddleware` для подписки на начало запроса.
* Добавлена поддержка `ListQueueConsumerRegistrations`.
* Добавлен интерфейс callback мониторинга для `MultiYTsaurusClient`.
* Выполнен рефакторинг `MultiYTsaurusClient`.
* Добавлена поддержка `YT_BASE_LAYER`.
* Исправлена утечка ресурсов в `ClientPool`.

{% endcut %}


{% cut "**1.2.6**" %}

**Дата релиза:** 2024-09-05


**Страница релиза:** [1.2.6](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.6)


**Maven Central:** [1.2.6](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.6)


* Выпущен `YsonJsonConverter`.
* Добавлена поддержка типов `Date32`, `Datetime64`, `Timestamp64`, `Interval64`.
* Исправлена ошибка, из-за которой `writeTable` зависал, если схема таблицы не совпадала со схемой, указанной пользователем.

{% endcut %}

{% cut "**1.2.5**" %}

**Дата релиза:** 2024-08-20


**Страница релиза:** [1.2.5](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.5)


**Maven Central:** [1.2.5](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.5)


* Добавлен `MultiYTsaurusClient`.
* Поддержка запроса `MultiLookupRows`.
* Исправлена ошибка, из-за которой при сбое подключения происходило бесконечное ожидание обнаружения прокси.
* Исправлена ошибка, из-за которой выходная таблица операции создавалась без указанной пользователем транзакции.

{% endcut %}


{% cut "**1.2.4**" %}

**Дата релиза:** 2024-06-18


**Страница релиза:** [1.2.4](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.4)


**Maven Central:** [1.2.4](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.4)


* Поддержка JPA-аннотаций `@Embedded`/`@Embeddable`.
* Поддержка URL-схемы для определения использования TLS.
* Реализованы методы API YT Query Tracker.


{% endcut %}


{% cut "**1.2.3**" %}

**Дата релиза:** 2024-05-27


**Страница релиза:** [1.2.3](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.3)


**Maven Central:** [1.2.3](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.3)


* Добавлен `DiscoveryClient`.
* В полях `@Entity` поддерживаются следующие типы (для указания типа используйте `@Column(columnDefinition=“...”)`):
    * enum -> utf8/string; 
    * String -> string;
    * Instant -> int64;
    * YsonSerializable -> yson.
* Исправлена ошибка, из-за которой `YTsaurusClient` не завершал работу.

{% endcut %}


{% cut "**1.2.2**" %}

**Дата релиза:** 2024-04-11


**Страница релиза:** [1.2.2](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.2)


**Maven Central:** [1.2.2](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.2)


* Добавлена поддержка значений-плейсхолдеров в `SelectRowsRequest`.
* Добавлена поддержка указания имени сети прокси.
* Добавлена поддержка set(Input/Output)Format в CommandSpec.
* Исправлена ошибка, из-за которой в SyncTableReader возникало исключение `NoSuchElementException`.
* Исправлена ошибка, из-за которой таблица пересоздавалась при записи без параметра "append".

{% endcut %}


{% cut "**1.2.1**" %}

**Дата релиза:** 2024-01-29


**Страница релиза:** [1.2.1](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.1)


**Maven Central:** [1.2.1](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.1)


* Добавлена поддержка сериализуемого mapper/reducer.
* Добавлен метод `completeOperation`.
* Реализованы три метода API YT Queues: registerQueueConsumer, advanceConsumer, pullConsumer.
* В MultiTablePartition добавлен AggregateStatistics.
* Прочие небольшие исправления ошибок.

{% endcut %}


{% cut "**1.2.0**" %}

**Дата релиза:** 2023-09-18


**Страница релиза:** [1.2.0](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.0)


**Maven Central:** [1.2.0](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.0)


- Исправлена ошибка, из-за которой внутренние потоки `SyncTableReaderImpl` не завершались.
- В запросе `WriteTable` опция `needRetries` по умолчанию установлена в значение `true`.
- В запросе `WriteTable` теперь есть `builder(Class)`; используя его, можно не указывать `SerializationContext`, если класс отмечен аннотацией `@Entity`, реализует интерфейс `com.google.protobuf.Message` или `tech.ytsaurus.ysontree.YTreeMapNode` (форматы сериализации будут `skiff`, `protobuf` или `wire` соответственно).
- Сеттеры `setPath(String)` в билдерах `WriteTable` и `ReadTable` помечены как `@Deprecated`.
- Изменены интерфейсы билдеров запросов `GetNode` и `ListNode`: в метод `setAttributes` вместо `ColumnFilter` передается `List<String>`, аргумент `null` означает `universal filter` (должны быть возвращены все атрибуты).
- В `YTsaurusClientConfig` добавлен флаг `useTLS`; если он установлен в `true`, для `discover_proxies` будет использоваться `https`.

{% endcut %}


{% cut "**1.1.1**" %}

**Дата релиза:** 2023-07-26


**Страница релиза:** [1.1.1](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.1.1)


**Maven Central:** [1.1.1](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.1.1)


- Исправлена проверка схем `@Entity`: чтение подмножества колонок таблицы, надмножества колонок (если типы дополнительных колонок — `nullable`), запись подмножества колонок (если типы отсутствующих колонок — `nullable`).
- В полях `@Entity` поддерживаются следующие типы:
     - `utf8` -> `String`;
     - `string` -> `byte[]`;
     - `uuid` -> `tech.ytsaurus.core.GUID`;
     - `timestamp` -> `java.time.Instant`.
- Если операция, запущенная `SyncYTsaurusClient`, завершается ошибкой, будет выброшено исключение.
- В `YTsaurusClientConfig` добавлен флаг `ignoreBalancers`, который позволяет игнорировать адреса балансировщиков и находить только адреса rpc-прокси.

{% endcut %}
