# Companion в {{product-name}} Flow

Во Flow имеется возможность запуска пользовательского кода в отдельном процессе. Такой процесс называется процессом-компаньоном.

## Области применения компаньонов
### Используется сейчас

- Поддержка вычислений на языках, отличных от [C++](../../../flow/cpp/getting-started.md), таких как [Python](../../../flow/python/getting-started.md) и [Java и Kotlin](../../../flow/java/getting-started.md), а также [Go](../../../flow/go/getting-started.md).
- Запуск пользовательского C++ кода в отдельном процессе через [C++-компаньон](#cpp-companion).

### Планы

- Горячее обновление пользовательского кода без остановки [пайплайна](../../../flow/concepts/glossary.md#pipeline).

## Схема работы {#schema}

При использовании компаньона [Computation](../../../flow/concepts/glossary.md#stream-and-computation) состоит из двух частей: специализированного Computation-a на стороне [Worker](../../../flow/concepts/glossary.md#worker)-a и облегчённого Computation-a на стороне компаньона.

{% note info %}

Вся бизнес-логика разрабатывается на выбранном языке программирования на стороне компаньона, а форма пайплайна по-прежнему конфигурируется через [спеку](../../../flow/concepts/spec.md). В этой схеме работы воркер становится инфраструктурным бинарником, который не зависит от логики пайплайна, то есть при использовании Python, Go, Java или Kotlin пользовательский код на C++ писать **не нужно**.

{% endnote %}

Computation на стороне Worker-a собирает батч сообщений, обогащает его всей необходимой для обработки информацией (стейты, параметры, значения watermarks и т.п.) и отправляет его компаньону на том же хосте. C++-компаньоны по умолчанию используют YT RPC через Unix-сокет. Менеджер C++-компаньонов также поддерживает YT RPC через TCP. Компаньоны на Python, Go и JVM используют gRPC.

Батч формируется без учёта [ключей](../../../flow/concepts/glossary.md#key) — один запрос может содержать сообщения с разными ключами; так воркер собирает батчи для любых компьютейшенов. Группировки по ключам в протоколе компаньона нет: если бизнес-логике нужна обработка по ключам, она выполняется в коде компаньона — см. пример для [Python](../../../flow/python/computation.md#batch-function).

Вывод компаньон возвращает группами; каждая группа несёт [lineage](../../../flow/concepts/lineage.md) — список id входных сообщений батча, из которых получен её вывод (с ключами lineage не связан). Когда lineage необходимо задавать явно и что именно указывать — см. [Когда задавать lineage явно](../../../flow/concepts/lineage.md#explicit-lineage).

В режиме Unix-сокета воркер или контроллер создаёт сокет в каталоге с правами `0700` внутри рабочей директории джобы. Сокет изолирует джобы с разными UID или раздельной видимостью файловой системы. Джобы с общим UID и общей видимостью файловой системы могут обращаться к сокетам друг друга.

![](../../../flow/_images/companion_v1.svg){inline=false}

Flow запускает компаньона, когда отдельный воркер или контроллер загружает ресурс `CompanionManager`. Flow передаёт батчи компьютейшенов компаньонам воркеров. SDK для Python, Java/Kotlin и C++ позволяют размещать [ресурсы](../../../flow/concepts/glossary.md#resource) в компаньонах обеих ролей. Компаньоны на Go запускаются только на воркерах.

### Конфигурация

Пример объявления ресурса в статической спеке для Java:

```yson
"CompanionManager" = {
    "resource_class_name" = "NYT::NFlow::NCompanion::TJavaCompanionManager";
    "parameters" = {
        "main_class" = "tech.ytsaurus.flow.examples.wordcount.WordCountApplication";
        "timeout" = "10s";
        "process_batch_timeout" = "10m";
        "jdk_bin_path" = "/app/ytflow/jdk/bin/java";
        "classpath" = "/app/ytflow/lib/*";
    };
    "dependencies" = {};
};
```

Подробное описание всех параметров `TCompanionManagerParameters` см. в разделе [Конфигурация ресурса CompanionManager](../../../flow/java/computation.md#companion-manager).

Конфигурация Python-компаньона описана в разделе [Конфигурация ресурса CompanionManager (Python)](../../../flow/python/computation.md#companion-manager).

Пример объявления Computation в статической спеке:
```yson
"computations" = {
    "mapper" = {
        "computation_class_name" = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
        "group_by_schema" = [
            {"name" = "hash"; "expression" = "farm_hash(word)"; "type" = "uint64"; required = %true;};
            {"name" = "word"; "type" = "string";};
        ];
        "input_stream_ids" = ["words"];
        "output_stream_ids" = [];
        "required_resource_ids" = {
            "CompanionManager" = {
                "controller" = false;
                "worker" = true;
            };
        };
        "parameters" = {
            "internal_states" = ["word-state"];
        };
    };
};
```

Ключевое в данном примере – использование ресурса `CompanionManager` для запуска процесса-компаньона и специализированный класс Computation-a `NYT::NFlow::NCompanion::TTransformCompanionComputation`.

### Таймауты запросов к компаньону {#timeouts}

В статической спеке в секции `parameters` ресурса `CompanionManager` для любого SDK можно задать два таймаута.

- `timeout` ограничивает время каждого служебного запроса, включая `CompanionInfo`. Значение по умолчанию — `10s`.
- `process_batch_timeout` ограничивает время одной попытки обработки всего батча, включая все последовательные ожидания. Значение по умолчанию — `10m`.

Если раньше вы ограничивали время обработки батча с помощью `timeout`, задайте такое же значение в `process_batch_timeout`.

### C++ компаньон {#cpp-companion}

Пользовательский C++ код тоже можно вынести из воркера в отдельный процесс. SDK находится в `yt/yt/flow/library/cpp/companion/server`: пользователь объявляет обслуживаемые Computation-ы в `TPipeline`, указывая тип process function (типизированное объявление заменяет `YT_FLOW_DEFINE_PROCESS_FUNCTION`), и собирает отдельный бинарник с точкой входа `RunCompanionMain`:

```cpp
int main(int argc, const char** argv)
{
    NYT::NFlow::NCompanionServer::TPipeline pipeline;
    pipeline.AddSource<TMyReadFunction, TMyReadParameters>("reader");
    pipeline.AddTransform<TMyMapFunction>("mapper");
    return NYT::NFlow::NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline));
}
```

Функция выбирается по имени из поля `processing_function` спеки Computation-а — так же, как во внутрипроцессных адаптерах `TProcessFunctionComputation`. Воркер запускает бинарник через универсальный ресурс `TCompanionManager`:

```yson
"CompanionManager" = {
    "resource_class_name" = "NYT::NFlow::NCompanion::TCompanionManager";
    "parameters" = {
        "transport" = "yt_rpc";
        "entrypoint" = {
            "executable" = "/path/to/my_companion";
        };
    };
};
```

Process function в компаньоне может брать в `Init` HTTP-клиенты из `IRuntimeInitContext` (`GetHttpClient()`, `GetHttpsClient()`). Клиенты настраиваются полями `http_client_config`, `https_client_config` и `http_poller_threads` блока `companion` конфига воркера ([TCompanionConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_NCompanion_TCompanionConfig)).

При обработке батча C++ process-функция может [запросить квоту у распределённого троттлера](../../../flow/cpp/companion.md#throttlers) через `IRuntimeContext`. Если меняется только `dynamic_spec/throttlers`, джоб продолжает работать, а сохранённые указатели на троттлеры остаются действительными.

Ограничения C++ компаньона:

- не поддерживаются sync process function-ы (у протокола компаньона нет фазы Sync): функция, переопределяющая `Sync`, отклоняется при инициализации;
- не поддерживаются графы process function-ов;
- `AsPartition()` и `AsKey()` контекста инициализации, а также join по внутреннему стейту (`CreateJoinedStateKeyProvider`) не поддерживаются и выбрасывают исключение;
- не поддерживается `AddFailedMessage`;
- в `TProcessFunctionContext` заполнены `InitContext`, `ComputationSpec`, `Logger`, `StatusProfiler` и `Invoker`. Функция может планировать обратные вызовы на сериализованном invoker задания и дожидаться их выполнения через `WaitFor`. Поля `ClientsCache` и `RetryableClient` равны `nullptr`.
- внутренний стейт нужно объявить в параметре `internal_states` компьютейшена, а его holder должен поддерживать YSON-сериализацию;
- читать и удалять изменяемый внутренний и внешний стейт можно только для ключей сообщений, таймеров и визитов текущего батча. Обращение к другому ключу приводит к ошибке. Воркер передаёт стейт вместе с батчем. `PreloadKeyStates` только проверяет запрошенные ключи и возвращает уже завершённый future. Проверка проходит и для ключа батча без сохранённого значения. Если хотя бы один ключ вне батча, future содержит ошибку;
- `GetStreamSpecs()->ComputeKey()` не вычисляет ключ, если в `group_by_schema` есть вычисляемые колонки: компаньон не вычисляет выражения. Ключ приходит вместе с сообщением — используйте `message->Key`;
- внешние стейты поддерживаются только в виде `TSimpleExternalState`;
- таймеры на выходе могут указывать только ключ одной из родительских сущностей батча;
- компаньон работает одним многопоточным процессом.

Для `ProcessBatch` и `ProcessBatchWithCallbacks` по YT RPC действует лимит 1 ГиБ отдельно на запрос и на ответ. В лимит входит суммарный размер protobuf-тела и статических вложений. Компаньон проверяет размер ответа после обработки батча. Если ответ превышает лимит, клиент компаньона на воркере завершает вызов с ошибкой `CompanionBatchTooLarge` без повтора.

Пример: `yt/yt/flow/examples/cpp/companion_word_count`.

Регистрация, сборочные зависимости и подключение к воркеру описаны в статье [Запуск C++ process-функций в companion](../../../flow/cpp/companion.md). [Ресурсы, размещённые в companion](#companion-resources), доступны через `GetStaticResource`; ресурсы, существующие только в воркере, не переносятся автоматически.

#### Перенос сохранённого внутреннего состояния {#internal-state-migration}

Чтобы перевести действующий компьютейшен на C++ companion, см. [пошаговую инструкцию](../../../flow/cpp/move-to-companion.md). В ней разобраны перенос функции, проверка накопленных значений и откат.

### Подключение ресурсов companion {#companion-resources}

Ресурс создаётся в процессе-компаньоне. Воркер или контроллер хранит прокси ресурса и передаёт ему команды жизненного цикла. API ресурсов описаны для [Go](../../../flow/go/computation.md#companion-resources), [Python](../../../flow/python/resources.md), [Java и Kotlin](../../../flow/java/resources.md) и [C++](../../../flow/cpp/companion.md#resources-and-http).

Три имени выполняют разные задачи:

#|
|| **Имя** | **Где используется** ||
|| Имя реализации | `parameters.companion_resource_class` выбирает фабрику, зарегистрированную в companion. ||
|| Идентификатор ресурса | Ключ в `spec.resources` обозначает один ресурс пайплайна. Разные идентификаторы могут использовать одну реализацию. ||
|| Псевдоним | Зависимость или требование компьютейшена может предоставлять ресурс под именем `alias`. Если псевдоним не задан, поиск использует идентификатор ресурса. ||
|#

Зарегистрируйте реализацию в SDK выбранного языка и подключите её в спецификации:

1. Настройте менеджер companion по руководству по началу работы для выбранного языка.
1. Добавьте ресурс в `spec.resources` с `resource_class_name = "NYT::NFlow::NCompanion::TCompanionResource"`. В `parameters.companion_resource_class` укажите зарегистрированное имя реализации; в тот же словарь `parameters` добавьте свои статические параметры.
1. В `dependencies` ресурса добавьте менеджер под псевдонимом `CompanionManager`. Псевдоним можно опустить, если идентификатор менеджера — `CompanionManager`.
1. В том же словаре объявите остальные зависимости, размещённые в компаньоне. Их псевдонимы действуют в контексте зависимостей этого ресурса. Flow инициализирует зависимости раньше зависимых ресурсов на том же узле.
1. В `required_resource_ids` компьютейшена укажите флаги `worker` и `controller` для ресурса, размещённого в компаньоне. Они определяют, где загружается ресурс, и по умолчанию равны `%true`. Если компьютейшен работает в компаньоне воркера, добавьте также требование менеджера на воркере под псевдонимом `CompanionManager`. Пользовательский код обращается к размещённому ресурсу по его псевдониму.
1. Динамические параметры ресурса задайте в `dynamic_spec.resources.<resource_id>.parameters`. Flow передаёт обновления методам жизненного цикла. При изменении статической конфигурации соблюдайте [правила настройки пайплайна](../../../flow/devops/vanilla/releases.md#release-and-configure-basic-rules).

См. поддерживаемые спецификации [Go]({{source-root}}/yt/yt/flow/tests/companion/resource/go/pipeline/pipeline.yson), [Python]({{source-root}}/yt/yt/flow/tests/companion/resource/python/pipeline.yson), [JVM]({{source-root}}/yt/yt/flow/tests/companion/resource/java/companion/src/main/resources/pipeline.yson) и [C++]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/pipeline.yson). В них различаются идентификатор ресурса `greeting`, псевдоним компьютейшена `greeting_view` и локальный псевдоним зависимости `dependency`.

#### Инициализация и восстановление {#companion-resource-failures}

Параметр прокси `parameters.init_backoff` управляет повторами при начальной загрузке. Незарегистрированный класс ресурса, неподдерживаемая команда ресурса или устаревший экземпляр завершают эту попытку загрузки без цикла повторов для временных ошибок. Если класс не найден, сравните `companion_resource_class` с регистрацией в фактически запускаемом исполняемом файле companion.

Параметр `parameters.keep_alive_interval` задаёт период идемпотентной инициализации и должен быть положительным. Повторная инициализация неизменившегося работающего экземпляра не вызывает фабрику или `load` заново. Периодическая инициализация позволяет повторить неудачную переконфигурацию и восстановить ресурсы после перезапуска процесса companion. При изменении экземпляра зависимости зависимый ресурс может быть создан заново с обновлённой привязкой.

Батчи передают точные ссылки на экземпляры и конфигурации ресурсов. Если ссылка отсутствует или устарела, батч не попадает в пользовательский код; воркер может инициализировать граф и повторить обработку. Этот механизм не синхронизирует изменяемые данные ресурса, уже полученного батчем. Соблюдайте правила жизненного цикла и конкурентного доступа для выбранного языка.

### Метрики на стороне воркера {#worker-metrics}

Воркер сообщает о состоянии связи с компаньоном на любом языке:

- `yt.flow.worker.computation.companion_client.retry_count` считает повторные вызовы компаньона из компьютейшена, с тегом `computation_id`. Тег `operation` называет вызов: `DoProcess`, `GetCompanionInfo`, `PutJob` или `ResourceExecute`.
- `yt.flow.worker.resource.companion_client.retry_count` считает повторные вызовы менеджера компаньона и прокси ресурсов, размещённых в компаньоне. Тег `resource` указывает ресурс.
- `yt.flow.worker.resource.companion_resource.init_retry_count` считает повторы начальной загрузки ресурса, размещённого в компаньоне; см. [Инициализация и восстановление](#companion-resource-failures).
- `yt.flow.worker.resource.companion_manager.restarts` считает перезапуски процесса компаньона.

Стандартные метрики `yt.rpc.client.*` описывают RPC-запросы к компаньону: время запроса, размеры запроса и ответа, число ошибок и таймаутов. Они размечены по методу, а не по компьютейшену.

### Виды Computation-ов для работы с компаньонами

- `NYT::NFlow::NCompanion::TSwiftMapCompanionComputation`: Реализация [TSwiftMapComputation](../../../flow/concepts/computation.md#tswiftmapcomputation) делегирующая обработку данных процессу-компаньону.
- `NYT::NFlow::NCompanion::TSwiftOrderedSourceCompanionComputation`: Реализация [TSwiftOrderedSourceComputation](../../../flow/concepts/computation.md#tswiftorderedsourcecomputation) делегирующая обработку данных процессу-компаньону.
- `NYT::NFlow::NCompanion::TTransformCompanionComputation`: Реализация [TTransformComputation](../../../flow/concepts/computation.md#ttransformcomputation) делегирующая обработку данных процессу-компаньону.
- `NYT::NFlow::NCompanion::TTransformOrderedSourceCompanionComputation`: Реализация [TTransformOrderedSourceComputation](../../../flow/concepts/computation.md#ttransformorderedsourcecomputation) делегирующая обработку данных процессу-компаньону.

`TSwiftMapCompanionComputation` принимает на вход только сообщения. Если в спеке заданы потоки таймеров (`timer_streams`) или визитов ключей (`key_visitor_streams`), проверка спеки завершится ошибкой. Таймер на выходе приводит к ошибке обработки батча.

Чтобы обогащать сообщения данными из внешней таблицы, объявите [джойнер внешнего стейта](../../../flow/cpp/state.md#external-state-joiner) в секции `external_state_joiners`. Например, используйте `NYT::NFlow::TSimpleExternalStateJoiner`. Джойнер даёт доступ к данным только на чтение. В обоих режимах Swift Map компаньон поддерживает только джойнеры, которые получают ключи из сообщений. Для них требуется автоматическая предзагрузка (`auto_preload = %true`, значение по умолчанию). Выберите джойнер и формат стейта, которые поддерживает SDK компаньона.

По умолчанию джойнер использует ключ группировки компьютейшена. Чтобы вычислять другой ключ по данным сообщения, задайте `join_on/key_schema_override`. Чтобы указать входные стримы, из сообщений которых джойнер берёт ключи для поиска, задайте `join_on/key_provider_streams`. Для `TSimpleExternalStateJoiner` схема ключа таблицы справочника должна соответствовать `join_on/key_schema_override`, если задано переопределение, или `group_by_schema` компьютейшена в остальных случаях. Например, при группировке по `word` и соединении по `tag` ключ таблицы справочника — `tag`. Для сообщения с `word=alpha` и `tag=beta` джойнер ищет строку по ключу `beta`.

Для внешнего стейта в формате строк таблицы `TJoinedStateKeyClient::GetState(message)` в C++ вычисляет ключ поиска по данным сообщения. Аксессоры Python, Go и Java/Kotlin, которые принимают сообщение, используют ключ группировки. Если ключ поиска отличается, передайте его явно. Для сообщения из выбранного входного стрима соберите `Payload`, который соответствует ключу, переданному воркером. Используйте колонки переопределённой схемы, сохраняя их порядок и типы.

- В Python вызовите `ctx.joined_external_state(name, dataclasses.replace(message, key=join_key))`. При отправке выходных сообщений используйте исходное сообщение.
- В Go получите объект состояния через `rt.JoinedExternalState(name)` и вызовите `holder.Get(joinKey)`.
- В Java или Kotlin передайте в `ctx.getState(StateDescriptors.externalReadOnly(name), keyed)` объект `Keyed`, который возвращает ключ поиска, например `() -> joinKey` в Java или `Keyed { joinKey }` в Kotlin.

При повторной обработке джойнер может прочитать более новое значение из справочника. Режим Swift Map по умолчанию требует [детерминированности](../../../flow/concepts/swift.md#determinism). При повторном вычислении должны сохраняться число и порядок выходных сообщений, их ключи, идентификаторы, время события и связь с родительскими сообщениями. Если `watermark_strategy/event_timestamp_assigner/column` указывает на поле, заполненное из справочника, время события также должно оставаться прежним.

Могут меняться только значения неключевых полей, которые не влияют на ключи сообщений в нижестоящих компьютейшенах. При этом нижестоящие компьютейшены могут сохранить разные значения этих полей. Проверьте, что пайплайн корректно работает с такими различиями.

Параметр `parameters/allow_batching_with_relaxed_guarantees = %true` включает [батчинг с гарантией at-least-once](../../../flow/concepts/guarantees.md#swift-allow-batching-with-relaxed-guarantees). Если справочник может меняться, используйте `TTransformCompanionComputation` в режиме `exactly_once`, который действует по умолчанию, чтобы материализовать и зафиксировать выходные сообщения одной успешной попытки обработки.

Перед обновлением проверьте статические спеки компьютейшенов `TSwiftMapCompanionComputation` на наличие джойнеров с `auto_preload = %false`. Обновлённый контроллер отклонит такие спеки даже после полной остановки пайплайнов с обработкой всех сообщений. Удалите неиспользуемые джойнеры из статических спек на остановленных пайплайнах.

`TTransformCompanionComputation` отклоняет спеку, в которой у менеджера внешнего стейта задано `auto_preload = %false`: компаньон получает стейты вместе с батчем и не может загрузить их по запросу.

Для Source-компьютейшена доступны два режима. `TSwiftOrderedSourceCompanionComputation` не материализует выход и требует детерминированной обработки без пользовательского стейта. `TTransformOrderedSourceCompanionComputation` материализует выход и фиксирует его вместе с внутренним стейтом и смещением источника в транзакции эпохи. Его следует выбирать для недетерминированной обработки или работы с внутренним стейтом; ключом такого стейта служит ключ партиции источника. Ограничения спеки совпадают с [TTransformOrderedSourceComputation](../../../flow/concepts/computation.md#ttransformorderedsourcecomputation).

Подробнее о реализации пайплайнов с использованием компаньонов: [Java и Kotlin](../../../flow/java/getting-started.md), [Python](../../../flow/python/getting-started.md), [Go](../../../flow/go/getting-started.md).

## См. также

- [Computation](../../../flow/concepts/computation.md)
- [Быстрый старт (Java)](../../../flow/java/getting-started.md)
- [Быстрый старт (Python)](../../../flow/python/getting-started.md)
- [Быстрый старт (Go)](../../../flow/go/getting-started.md)
