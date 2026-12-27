# Конфигурационные параметры для запуска Spark задач

В данном разделе приведён список конфигурационных параметров, которые можно передавать при запуске задач на Spark. Для этого используется стандартный способ указания дополнительных параметров через опцию `--conf` основных Spark команд, таких как `spark-submit`, `spark-shell`, а также {{product-name}}-обёрток над ними `spark-submit-yt` и `spark-shell-yt`.

[Источники и приоритет конфигурации](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#config-sources) описаны в разделе о прямом сабмите.

## Основные опции { #main }

Большинство опций доступны начиная с версии 1.23.0, если не указано иное.

| **Параметр** | **Значение по умолчанию** | **Описание** | **С какой версии** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.yt.write.batchSize` | `500000` | Размер данных, отправляемых через одну операцию `WriteTable` | - |
| `spark.yt.write.miniBatchSize` | `1000` | Размер блока данных, отправляемого в `WriteTable` | - |
| `spark.yt.write.timeout` | `120 seconds` | Ограничение на ожидание записи одного блока данных | - |
| `spark.yt.write.dynBatchSize` | `50000` | Максимальное количество строк в одной операции записи в динамическую таблицу. Используется в [Structured Streaming](../../../../../user-guide/data-processing/spyt/structured-streaming/index.md) | 2.6.5 |
| `spark.yt.write.typeV3.enabled` (`spark.yt.write.writingTypeV3.enabled` до 1.75.2) | `true` | Запись таблиц со схемой в формате [type_v3](../../../../../user-guide/storage/data-types.md) вместо `type_v1` | 1.75.3 |
| `spark.yt.read.vectorized.capacity` | `1000` | Максимальное количество строк в батче при чтении через `wire` протокол | - |
| `spark.yt.read.arrow.enabled` | `true` | Использовать `arrow` формат для чтения данных (если это возможно) | - |
| `spark.yt.read.ysonAsVariant.enabled` | `false` | Начиная с Spark 4.0 читать колонки YSON верхнего уровня без указания типа как Spark Variant. | 2.12.0 |
| `spark.hadoop.yt.timeout` | `300 seconds` | Таймаут на чтение из {{product-name}} | - |
| `spark.hadoop.yt.httpConnectProxy` | - | Адрес HTTP-прокси в формате `host:port`. Через него клиент запрашивает адреса RPC-прокси и устанавливает TCP-соединения методом HTTP CONNECT. Соединения с локальным job proxy через Unix-сокет идут напрямую. | 2.12.0 |
| `spark.yt.read.typeV3.enabled` (`spark.yt.read.parsingTypeV3.enabled` до 1.75.2) | `true` | Чтение таблиц со схемой в формате [type_v3](../../../../../user-guide/storage/data-types.md) вместо `type_v1` | 1.75.3 |
| `spark.yt.read.keyColumnsFilterPushdown.enabled` | `true` | Использовать фильтры Spark-запроса для выборочного чтения из {{product-name}} | - |
| `spark.yt.read.keyColumnsFilterPushdown.union.enabled` | `false` | Объединять все фильтры в непрерывный диапазон при выборочном чтении | - |
| `spark.yt.read.keyColumnsFilterPushdown.unionBroadcastPruning.enabled` | `false` | Читать в ветвях `UNION ALL` диапазоны статических таблиц {{product-name}} по ключам, которые Spark разослал экзекьюторам для внутреннего соединения. Доступно для Spark 4.2 и новее. Настройки `spark.yt.read.keyColumnsFilterPushdown.enabled=true` и `spark.sql.optimizer.dynamicPartitionPruning.enabled=true` должны быть включены | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.directBroadcastPruning.enabled` | `false` | Ограничивать чтение статической таблицы {{product-name}} ключами рассылки при внутреннем соединении. Требует Spark 4.2+ и фильтра Блума, построенного на разосланной стороне во время выполнения. Настройки `spark.yt.read.keyColumnsFilterPushdown.enabled=true` и `spark.sql.optimizer.dynamicPartitionPruning.enabled=true` должны быть включены | 2.12.0 |
| `spark.yt.read.earlyAggregateReuse.enabled` | `false` | Объединять совместимые агрегации над одними данными {{product-name}} до передачи условий фильтрации в источник. Доступно для Spark 4.2 и новее | 2.12.0 |
| `spark.yt.read.sharedAggregateCte.enabled` | `false` | Повторно использовать результат подзапроса `WITH`, который соединяет таблицы и вычисляет агрегаты, если к нему обращаются несколько раз и хотя бы одна агрегация без группировки использует все его строки. Доступно для Spark 4.2 и новее при `spark.sql.exchange.reuse=true` | 2.12.0 |
| `spark.yt.read.keyOnlyBroadcastMaxBytes` | `0` | Задать верхнюю границу оценочного размера в байтах для рассылки стороны соединения, которая содержит только одну колонку-ключ типа `BIGINT`. Для расширения обычного порога укажите значение больше `spark.sql.autoBroadcastJoinThreshold`. Нужны неотрицательный порог и фиксированное число экзекьюторов. `0` выключает это правило | 2.12.0 |
| `spark.yt.read.compositeBroadcastMaxBytes` | `0` | Задать верхнюю границу оценочного размера в байтах для рассылки отфильтрованной стороны внутреннего соединения по нескольким целочисленным ключам. Укажите значение больше неотрицательного `spark.sql.autoBroadcastJoinThreshold` и задайте фиксированное число экзекьюторов. Нужны оценки числа строк обеих сторон. Для их получения можно включить `spark.sql.cbo.enabled=true`. `0` выключает это правило | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.mergeAdjacent.enabled` | `false` | Объединять диапазоны по соседним целочисленным значениям ключа в один диапазон | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.ytPathCount.limit` | `100` | Максимальное количество диапазонов таблицы при выборочном чтении | - |
| `spark.yt.read.hashBucketing.enabled` | `false` | Распознавать статические таблицы с hash-бакетами при чтении через каталог `ytsaurus` | 2.12.0 |
| `spark.yt.read.hashBucketing.maxBuckets` | `4096` | Максимальное поддерживаемое число бакетов. При превышении используется обычное чтение | 2.12.0 |
| `spark.yt.read.hashBucketing.clipRangesByStatistics` | `true` | Использовать статистики ключевых колонок для оптимизации диапазонов чтения | 2.12.0 |
| `spark.yt.transaction.timeout` | `5 minutes` | Таймаут на транзакцию записывающей операции | - |
| `spark.yt.transaction.pingInterval` | `30 seconds` | Периодичность пингования транзакции записывающей операции | - |
| `spark.yt.globalTransaction.enabled` | `false` | Использовать [глобальную транзакцию](../../../../../user-guide/data-processing/spyt/read-transaction.md) | - |
| `spark.yt.globalTransaction.id` | `None` | Идентификатор глобальной транзакции | - |
| `spark.yt.globalTransaction.timeout` | `5 minutes` | Таймаут глобальной транзакции | - |
| `spark.yt.streaming.transactional` | `false` | Включить [транзакционный режим стриминга](../../../../../user-guide/data-processing/spyt/structured-streaming/exactly-once/transactional-mode.md) для гарантии `exactly-once`. Требует также `spark.ytsaurus.rpc.job.proxy.enabled = false` | 2.10 |
| `spark.hadoop.yt.user` | - | Имя пользователя {{product-name}} | - |
| `spark.hadoop.yt.token` | - | Токен пользователя {{product-name}} | - |
| `spark.hadoop.yt.clientAuthProvider` | - | Полное имя класса, реализующего `tech.ytsaurus.spyt.wrapper.client.YtClientAuthProvider`. Передайте JAR через `--jars`. Класс должен быть без состояния, с открытым конструктором без аргументов. Провайдер получает учётные данные в JVM драйвера или экзекьютора и возвращает `YTsaurusClientAuth` | 2.12.0 |
| `spark.hadoop.yt.clientAuthProviderConfig` | Пустая строка | Несекретный профиль, который SPYT передаёт провайдеру вместе с настройками клиента. Используйте один профиль для доступа к одному кластеру {{product-name}} в рамках Spark-приложения | 2.12.0 |
| `spark.yt.read.ytPartitioning.enabled` | `true` | Использовать партиционирование таблиц средствами {{product-name}} | 1.72.0 |
| `spark.yt.read.ytPartitioning.compressedSize.enabled` | `false` | Включить партицирование данных при чтении по значению compressed size таблицы | 2.9.1 |
| `spark.yt.read.planOptimization.enabled` | `false` | Оптимизировать агрегации и джойны на сортированных входных данных | - |
| `spark.yt.read.countOptimization.enabled ` | `true` | Использовать метаданные для count() операций | - |
| `spark.yt.read.keyPartitioningSortedTables.enabled` | `true` | Использовать партиционирование по ключам для сортированных таблиц, необходимо для оптимизации планов | - |
| `spark.yt.read.keyPartitioningSortedTables.unionLimit` | `1` | Максимальное количество объединений партиций при переходе от чтения по индексам к чтению по ключам | - |
| `spark.yt.read.transactional` | `true` | Использовать snapshot lock для чтения в случае отсутствия транзакции. Рекомендуется отключать эту опцию в случае чтения неизменяемых данных для повышения производительности чтения | 2.6.0 |
| `spark.yt.read.listParentDirectories` | `true` | Пакетное чтение атрибутов по родительским директориям при чтении по списку таблиц. Помогает, если читается большое количество таблиц из одной родительской директории | 2.7.5 |
| `spark.yt.read.ytDistributedReading.enabled` | `true` | Использовать распределённое API для чтения данных из {{product-name}}. По умолчанию включено с SPYT 2.12.0. Данный способ позволяет уменьшить количество обращений к мастеру {{product-name}} при чтении, но пока не совместим с опцией `spark.yt.read.planOptimization.enabled`. Не применяется к упорядоченным динамическим таблицам: они читаются обычным способом | 2.8.0 |
| `spark.yt.write.distributed.enabled` | `false` | Использовать распределенное API для записи данных в {{product-name}}. Данный способ позволяет уменьшить количество обращений к мастеру {{product-name}} при записи, но применим только к работе со статическими таблицами | 2.8.0 |
| `spark.yt.read.ytOmitInaccessibleRows.enabled` | `true` | Пропускать строки, к которым нет доступа, вместо ошибки | 2.9.0 |
| `spark.yt.read.ytOmitInaccessibleColumns.enabled` | `true` | Пропускать колонки, к которым нет доступа, вместо ошибки | 2.9.0 |
| `spark.ytsaurus.throttling.maxConcurrency` | `100` | Максимальное количество одновременно выполняемых операций в {{product-name}}. Значение `0` снимает ограничение | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.requests.enabled` | `true` | Повторять запросы, отклонённые перегруженной прокси. Применяется к клиентам с фиксированным адресом прокси, в том числе к job proxy: клиенты с обнаружением прокси повторяют запросы и без этой опции. Повторяются ответы с кодами `RequestQueueSizeLimitExceeded`, `RpcRequestQueueSizeLimitExceeded` и `TooManyRequests`, а также сетевые таймауты и обрывы соединения, причём последние — без паузы. Повторяются только унарные запросы: чтение и запись данных идут потоком и не повторяются | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.additionalErrorCodes` | Пустой список | Дополнительные коды ошибок {{product-name}}, указанные через запятую, для повтора неудачных запросов при включённом `retry.requests.enabled`. Совпадение кода во вложенной ошибке тоже приводит к повтору всего запроса. | 2.12.0 |
| `spark.hadoop.ytsaurus.retry.maxRetries` | `3` | Сколько раз запрос повторяется после первой неудачной попытки | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.initialBackoff` | `3 seconds` | Пауза перед первым повтором | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.maxBackoff` | `30 seconds` | Верхняя граница паузы, которая удваивается после каждого повтора. Применяется только к коду `RequestQueueSizeLimitExceeded`, остальные повторяются через `initialBackoff` | 2.11.0 |

{wide-content title="Основные опции"}

## Опции для запуска задач напрямую { #direct-submit }

| **Параметр** | **Значение по умолчанию** | **Описание** | **С какой версии** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.config.global.path` | `//home/spark/conf/global` | Путь к документу с глобальной конфигурацией Spark и SPYT на кластере | 1.76.0 |
| `spark.ytsaurus.config.releases.path` | `//home/spark/conf/releases` для релизных версий, `//home/spark/conf/pre-releases` для предварительных версий | Путь к конфигурации релиза SPYT | 1.76.0 |
| `spark.ytsaurus.distributives.path` | `//home/spark/distrib` | Путь к директории с дистрибутивами Spark. Внутри этой директории структура имеет вид `a/b/c/spark-a.b.c-bin-hadoop3.tgz` | 2.0.0 |
| `spark.ytsaurus.config.launch.file` | `spark-launch-conf` | Название документа с конфигурацией релиза, который лежит внутри директории `spark.ytsaurus.config.releases.path` | 1.76.0 |
| `spark.ytsaurus.spyt.version` | Совпадает с версией SPYT на клиенте | Версия SPYT, которую нужно использовать на кластере при запуске Spark приложения. | 1.76.0 |
| `spark.ytsaurus.driver.maxFailures` | 5 | Максимально допустимое количество падений драйвера перед тем, как операция будет считаться неуспешной | 1.76.0 |
| `spark.ytsaurus.executor.maxFailures` | 10 | Максимально допустимое количество падений экзекьютора перед тем, как операция будет считаться неуспешной | 1.76.0 |
| `spark.ytsaurus.executor.operation.shutdown.delay` | 10000 | Максимально допустимое время в миллисекундах для ожидания завершения экзекьюторов при остановке приложения перед принудительной остановкой операции с экзекьюторами | 1.76.0 |
| `spark.ytsaurus.executor.appIdCheck.enabled` | `true` | При `true` драйвер регистрирует экзекьютор, только если переданный им `appId` совпадает с идентификатором текущего Spark-приложения[*](*executor-app-id) | 2.12.0 |
| `spark.ytsaurus.pool` | - | Пул планировщика, в котором необходимо запускать операции драйвера и экзекьютора | 1.78.0 |
| `spark.ytsaurus.python.binary.entry.point` | - | Функция, используемая в качестве точки входа при использовании скомпилированных Python задач | 2.4.0 |
| `spark.ytsaurus.python.executable` | - | Путь к интерпретатору python, используемый в драйвере и экзекьюторах | 1.78.0 |
| `spark.ytsaurus.tcp.proxy.enabled` | false | Используется ли TCP прокси для доступа к операции | 2.1.0 |
| `spark.ytsaurus.tcp.proxy.range.start` | 30000 | Минимальный номер порта для TCP прокси | 2.1.0 |
| `spark.ytsaurus.tcp.proxy.range.size` | 1000 | Размер диапазона портов, которые могут быть выделены для TCP прокси | 2.1.0 |
| `spark.ytsaurus.cuda.version` | - | Версия CUDA, используемая для Spark приложений. Имеет смысл, если расчеты используют GPU | 2.1.0 |
| `spark.ytsaurus.redirect.stdout.to.stderr` | false | Перенаправление вывода пользовательских скриптов из stdout в stderr | 2.1.0 |
| `spark.ytsaurus.remote.temp.files.directory` | `//tmp/yt_wrapper/file_storage` | Путь к кешу на кипарисе для загрузки локальных скриптов | 2.4.0 |
| `spark.ytsaurus.annotations` | - | Аннотации для операций с драйвером и экзекьюторами | 2.2.0 |
| `spark.ytsaurus.driver.annotations` | - | Аннотации для операции с драйвером | 2.2.0 |
| `spark.ytsaurus.executors.annotations` | - | Аннотации для операции с экзекьюторами | 2.2.0 |
| `spark.ytsaurus.driver.operation.parameters` | - | Дополнительные параметры операции драйвера в формате YSON | 2.6.0 |
| `spark.ytsaurus.driver.operation.alias` | - | Алиас для операции с драйвером. Алиас должен начинаться с символа `*` | 2.9.0 |
| `spark.ytsaurus.driver.task.parameters` | - | Дополнительные параметры таски в операции драйвера в формате YSON | 2.6.0 |
| `spark.ytsaurus.executor.operation.parameters` | - | Дополнительные параметры операции экзекьюторов в формате YSON | 2.6.0 |
| `spark.ytsaurus.executor.task.parameters` | - | Дополнительные параметры YTsaurus-таска экзекьюторов в формате YSON | 2.6.0 |
| `spark.ytsaurus.driver.watch` | true | Флаг для выполнения мониторинга операции с драйвером при выполнении в кластерном режиме | 2.4.2 |
| `spark.ytsaurus.network.project` | - | Название сетевого проекта, в котором запускается Spark приложения | 2.4.3 |
| `spark.hadoop.yt.mtn.enabled` | false | Флаг включения поддержки MTN | 2.4.3 |
| `spark.ytsaurus.squashfs.enabled` | false | Использование squashFS слоёв в {{product-name}} джобе вместо porto слоёв | 2.6.0 |
| `spark.ytsaurus.client.rpc.timeout` | - | Таймаут, используемый в rpc клиенте для старта {{product-name}} операций | 2.6.0 |
| `spark.ytsaurus.rpc.job.proxy.enabled` | true | Флаг использования rpc прокси, встроенной в job прокси | 2.6.0 |
| `spark.ytsaurus.java.home` | `/opt/jdk[11,17]` | Путь к домашней директории JDK, используемой в контейнерах кластера. Зависит от используемой JDK на клиентской стороне. Допустимы JDK11 и JDK17. | 2.6.0 |
| `spark.ytsaurus.shuffle.enabled` | false | Использовать [{{product-name}} Shuffle сервис](../../../../../user-guide/data-processing/spyt/shuffle.md) | 2.7.2 |
| `spark.ytsaurus.executor.state.poll.interval` | 20s | Период проверки состояния операции с экзекьюторами. Если эта операция находится в финальном статусе то драйвер будет остановлен | 2.8.0 |

{wide-content title="Опции для запуска задач напрямую"}

## Роли прокси { #proxy-roles }

Параметры задают строковые имена [ролей RPC-прокси](../../../../../admin-guide/cluster-access-proxy/index.md#proxy-role) для клиентов, использующих discovery. К клиентам данных через локальную RPC-прокси, встроенную в job-прокси, эти параметры не применяются.

| **Параметр** | **Значение по умолчанию** | **Описание** |
| ------------ | ------------------------- | ------------ |
| `spark.hadoop.yt.proxyRole` | Не задан | Роль RPC-прокси клиента запуска приложения. Используется также внутри кластера, если `spark.hadoop.yt.clusterProxyRole` не задан |
| `spark.hadoop.yt.clusterProxyRole` | Не задан | Роль RPC-прокси драйвера и экзекьюторов внутри кластера {{product-name}}. [Ограничения применения](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#cluster-proxy-role) |

Если роль не задана ни в одном из [источников конфигурации](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#config-sources), discovery запрашивает роль `default`.

Подробнее: [как используются роли](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#proxy-roles), [примеры настройки](../../../../../user-guide/data-processing/spyt/launch.md#proxy-roles-examples), [диагностика `Cannot get rpc proxies`](../../../../../user-guide/data-processing/spyt/problems.md#cannot-get-rpc-proxies).

## Опции для конфигурации {{product-name}} Shuffle сервиса { #shuffle }

| **Параметр** | **Значение по умолчанию** | **Описание** | **С какой версии** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.shuffle.transaction.timeout` | 5m | Таймаут транзакции, под которой записываются shuffle чанки. При штатной работе транзакция периодически пингуется драйвером, таймаут задаёт время между последним пингом и откатом транзакции с удалением чанков | 2.7.0 |
| `spark.ytsaurus.shuffle.account` | intermediate | [Аккаунт](../../../../../user-guide/storage/accounts.md), используемый для записи shuffle чанков | 2.7.0 |
| `spark.ytsaurus.shuffle.medium` | - | [Медиум](../../../../../user-guide/storage/media.md), используемый для записи shuffle чанков. По умолчанию равен установленному в системе | 2.7.0 |
| `spark.ytsaurus.shuffle.replication.factor` | - | Коэффициент репликации shuffle чанков. По умолчанию равен установленному в системе | 2.7.0 |
| `spark.ytsaurus.shuffle.partition.column` | partition | Название колонки в чанке, используемой для хранения номера целевой партиции | 2.7.0 |
| `spark.ytsaurus.shuffle.write.row.size` | 8m | Максимальный размер одной строки в чанке c shuffle данными. Данное значение не связано с размером непосредственно строк shuffle данных, это значение служит для разделения сериализованных shuffle данных по строкам чанка. Уменьшение этого значения приводит к большему количеству строк в чанке, при увеличении можно превысить максимально допустимый размер строки чанка | 2.7.0 |
| `spark.ytsaurus.shuffle.write.buffer.size` | 10 | Размер буфера записи (в количестве строк) shuffle данных в  {{product-name}}. Этот параметр необходимо выставлять вместе с `spark.ytsaurus.shuffle.write.row.size` для избежания переполнения оперативной памяти | 2.7.0 |
| `spark.ytsaurus.shuffle.config` | - | Конфигурация shuffle в [YSON](../../../../../user-guide/storage/yson.md) формате. Передаётся один раз при старте shuffle и используется всеми писателями и читателями этого shuffle. Может содержать только секцию используемого режима (другие ключи верхнего уровня — ошибка при регистрации shuffle): `{pull={reader=...;writer=...}}` при выключенном push-based shuffle (соответствует конфигурациям [TableReader](../../../../../user-guide/storage/io-configuration.md#table_reader) и [TableWriter](../../../../../user-guide/storage/io-configuration.md#table_writer)) либо `{push={writer=...;reader=...;journal_writer=...;session_pool=...}}` при включённом push-based shuffle | 2.12.0 |
| `spark.ytsaurus.shuffle.write.config` | - | Устарел с версии 2.12.0 и не учитывается. Используйте `spark.ytsaurus.shuffle.config` с `{pull={writer=...}}` | 2.7.0 |
| `spark.ytsaurus.shuffle.read.config` | - | Устарел с версии 2.12.0 и не учитывается. Используйте `spark.ytsaurus.shuffle.config` с `{pull={reader=...}}` | 2.7.0 |
| `spark.ytsaurus.shuffle.push.config` | - | Устарел с версии 2.12.0 и не учитывается. Используйте `spark.ytsaurus.shuffle.config` с секцией `{push={...}}`. | 2.12.0 |

{wide-content title="Опции для конфигурации {{product-name}} Shuffle сервиса"}

## Опции для конфигурации Spark Connect сервера { #spyt-connect }

| **Параметр** | **Значение по умолчанию** | **Описание** | **С какой версии** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.connect.idle.timeout` | 10m | Время ожидания после завершения выполнения последнего запроса до остановки сервера Spark Connect | 2.8.0 |
| `spark.ytsaurus.connect.token.refresh.period` | - | Периодичность пингования временного токена, используемого для выполнения запросов через Spark Connect. Используется только в связке с Query Tracker | 2.8.0 |

{wide-content title="Опции для конфигурации Spark Connect сервера"}

## Опции для запуска задач во внутреннем кластере { #spark-submit-yt-conf }

Для запуска задач во внутреннем кластере используется обёртка `spark-submit-yt`. Её параметры соответствуют параметрам команды `spark-submit` из дистрибутива Spark, за следующим исключением:

- Вместо параметра `--master` используются параметры `--proxy` и `--discovery-path`. Они определяют, какой {{product-name}} кластер будет использоваться для запуска вычислений, и в какой внутренний Spark кластер на этом {{product-name}} кластере будет отправлена задача, соответственно.

[*executor-app-id]: После сбоя {{product-name}} может перезапустить драйвер на том же хосте и порту. У нового Spark-приложения будет другой `appId`. Если экзекьютор от предыдущего запуска обратится по прежнему адресу со старым `appId`, драйвер отклонит его регистрацию.
