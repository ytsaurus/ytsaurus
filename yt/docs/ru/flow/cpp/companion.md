# Запуск C++ process-функций в companion

C++ companion SDK выполняет [process-функции](process-functions.md) в отдельном процессе под управлением воркера Flow. Этот вариант подходит, когда пользовательскому коду нужен отдельный исполняемый файл и адресное пространство. Соберите companion отдельно от воркера и раннера; воркер передаёт ему батчи через [протокол companion](../concepts/companion.md).

Этот справочник предполагает, что у вас уже есть C++ process-функция и вы знакомы с настройкой и развёртыванием пайплайна. Регистрация и подключение показаны в поддерживаемом [тестовом companion с ресурсами]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/main.cpp), его [сборочном файле]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/ya.make) и [спецификации пайплайна]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/pipeline.yson).

Если функция уже работает в процессе воркера, начните с инструкции [как перенести её в companion](move-to-companion.md).

## Регистрация функций и ресурсов {#registration}

Используйте `NYT::NFlow::NCompanionServer::TPipeline` из `yt/yt/flow/library/cpp/companion/server/pipeline.h`. Заполните его до запуска сервера:

- `AddTransform<TFunction, TStaticParameters, TDynamicParameters>(computationId)` объявляет обслуживаемый компьютейшен преобразования и регистрирует его process-функцию и схемы параметров.
- `AddSource<TFunction, TStaticParameters, TDynamicParameters>(computationId)` объявляет обслуживаемый компьютейшен источника. Оба типа параметров по умолчанию — `TEmptyProcessFunctionParameters`.
- `AddResource<TResource>()` регистрирует класс ресурса, размещённого в companion. Идентификаторы ресурсов задаются в спецификации, а не в этом вызове.

Идентификатор компьютейшена должен совпадать со спецификацией. Поле `processing_function` по-прежнему выбирает зарегистрированную функцию по имени C++-типа. Для этой регистрации типизированный API заменяет `YT_FLOW_DEFINE_PROCESS_FUNCTION`, а `AddResource` — `YT_FLOW_DEFINE_RESOURCE`. Не регистрируйте один тип обоими способами. Повторяющиеся идентификаторы компьютейшенов отклоняются.

Передайте заполненный пайплайн в `NYT::NFlow::NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline))` из `companion_main.h`. В `ya.make` исполняемого файла нужна зависимость от `yt/yt/flow/library/cpp/companion/server`; добавьте зависимости своих функций и ресурсов. В сборочном файле тестового companion выше приведён полный список зависимостей для этого примера.

### Регистрация упорядоченного источника {#ordered-source}

Метод `AddSource` регистрирует компьютейшен. Для обработки запросов `OrderedSourceExecute` зарегистрируйте фабрику в отдельном реестре упорядоченных источников с помощью `AddOrderedSource`. В примере класс `TEventsSource` реализует интерфейс `IHostedOrderedSource` и принимает в конструкторе `TOrderedSourceContext`. Добавьте фабрику до вызова `RunCompanionMain`:

```cpp
using namespace NYT::NFlow::NCompanionServer;

pipeline.AddOrderedSource("events", BIND([] (const TOrderedSourceContext& context) -> IHostedOrderedSourcePtr {
    return NYT::New<TEventsSource>(context);
}));
```

На стороне клиента укажите то же имя в поле `ConnectorClass`. Например, так можно запросить список партиций через локальный `ICompanionClient`:

```cpp
using namespace NYT::NFlow::NCompanion;

auto request = NYT::New<TCompanionOrderedSourceExecuteRequest>();
request->ConnectorClass = "events";
request->Operation = TCompanionOrderedSourceExecuteRequest::TListPartitions{};
auto response = NYT::NConcurrency::WaitFor(client->OrderedSourceExecute(request))
    .ValueOrThrow();
```

Перед использованием списка партиций проверьте, нет ли в `response->Result` ошибки `TError`.

Для каждого корректного запроса сервер вызывает фабрику и создаёт новый экземпляр источника. Вызовы могут выполняться параллельно. Если источнику нужны идентификатор или настройки, передавайте их в каждом запросе. Укажите идентификатор в поле `SourceIdentity`, а настройки — в поле `Parameters` в виде сериализованного YSON-словаря. Если не задать `Parameters`, клиент C++ отправит пустой словарь (`{}`). Сервер отклоняет значения других типов YSON до вызова фабрики.

## Подключение исполняемого файла к Flow {#wiring}

1. Разместите исполняемый файл и его зависимости в окружении каждой джобы, которая запускает компаньона. При [запуске в Vanilla](../devops/vanilla/initial-deploy.md) укажите локальный файл в `vanilla.worker.local_files` или `vanilla.controller.local_files`, чтобы доставить его в сэндбокс задачи.
1. Объявите ресурс `NYT::NFlow::NCompanion::TCompanionManager` и задайте `yt_rpc` в `parameters.transport`. В его `parameters.entrypoint` задайте в `executable` абсолютный путь в окружении джобы или `./<файл>` для бинарника, доставленного в сэндбокс. Поле `args` задаёт аргументы командной строки, а `env` — дополнительные переменные окружения.
1. Для каждого компьютейшена выберите [класс companion-компьютейшена](../concepts/companion.md#vidy-computation-ov-dlya-raboty-s-kompanonami) в `computation_class_name`, задайте `processing_function` и добавьте зависимость от менеджера на воркере под псевдонимом `CompanionManager` (`worker = %true`, `controller = %false`). Идентификатор компьютейшена должен совпадать с переданным в `AddTransform` или `AddSource`.
1. Если стандартный раннер `flow_server` использует типы функций, зарегистрированные только в companion, задайте `abort_on_specs_parseability_error = %false` в конфигурации раннера. Раннер не может разобрать тип функции, которого нет в его реестре. Исполняемый файл companion всё равно должен корректно зарегистрировать выбранную функцию и схемы параметров.

Чтобы разместить ресурс в компаньоне контроллера, следуйте [схеме подключения ресурсов](../concepts/companion.md#companion-resources) и укажите `controller = %true` в требовании ресурса.

По умолчанию менеджер использует Unix-сокет. Чтобы запустить YT RPC через TCP, задайте `parameters.use_unix_domain_socket = %false` в статической спецификации. Укажите `companion.port` в конфиге узла или выделите задаче не менее трёх портов в Vanilla, чтобы получить RPC-порт через `YT_PORT_2`. Перед применением изменения остановите джобы пайплайна.

В [тестовом окружении C++ companion]({{source-root}}/yt/yt/flow/library/python/integration_test_base/yt_flow_cpp_base.py) показано это разделение: раннером служит `flow_server`, а точка входа менеджера указывает на C++-файл. Интеграционный тест проверяет выходные данные со значениями, загруженными в обслуживающем процессе companion.

## Запуск и границы выполнения {#execution}

`RunCompanionMain` запускает сервер компаньона. Отдельный воркер или контроллер Flow задаёт `YT_FLOW_MODE` со значением `Worker` или `Controller` и передаёт `YT_FLOW_COMPANION_CONFIG` с параметром `transport = "yt_rpc"`. В режиме Unix-сокета узел передаёт абсолютный `unix_domain_socket_path` внутри рабочей директории джобы. При запуске через shell-скрипт используйте `exec`, чтобы компаньон был прямым дочерним процессом узла. В режиме TCP узел передаёт положительный `port`. Воркер передаёт компаньону батчи компьютейшенов. Контроллер использует компаньона для размещения ресурсов. Для запуска пайплайна используйте раннер Flow: точка входа компаньона не реализует команду запуска пайплайна.

C++ companion работает в одном многопоточном процессе. Обеспечьте безопасность конкурентного доступа к общим объектам.

Поддерживаемые интерфейсы и их границы описаны в разделе [Ограничения C++ companion](../concepts/companion.md#cpp-companion). Выбирайте режим размещения явно: не все возможности process-функций в воркере доступны в отдельном процессе.

## Ресурсы companion и HTTP-клиенты {#resources-and-http}

Зарегистрируйте классы ресурсов через `AddResource<TResource>()` и подключите прокси на воркере или контроллере по [общей схеме](../concepts/companion.md#companion-resources). В методе `Init` process-функции вызов `IRuntimeInitContext::GetStaticResource(alias)` возвращает привязанный ресурс на стороне companion. Этот путь показан в [тестовой функции]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/main.cpp). Ресурс, существующий только в воркере, не переносится в companion автоматически.

`IRuntimeInitContext::GetHttpClient()` и `GetHttpsClient()` предоставляют общие HTTP-клиенты. Задайте `http_client_config`, `https_client_config` и `http_poller_threads` в блоке `companion` конфигурации воркера; см. [TCompanionConfig](../generated_docs/all_yson_structs.md#NYT_NFlow_NCompanion_TCompanionConfig).

## Распределённые троттлеры {#throttlers}

Используйте тот же [API ручного троттлинга](../concepts/distributed_throttler.md#manual), что и в воркере. Объявите имя в `dynamic_spec/throttlers`. Дополнительный ресурс или порт не нужен.

Если воркер и C++ SDK поддерживают обратные вызовы по YT RPC, воркер использует `ProcessBatchWithCallbacks`, когда в итоговой конфигурации есть хотя бы один именованный троттлер. В неё по умолчанию входит встроенный троттлер `failed_messages`, поэтому обратные вызовы работают, даже если вы не указали `dynamic_spec/throttlers`. Запросы квоты и ответы передаются по тому же Unix-сокету или TCP-соединению, что и батч. Компаньон не открывает соединение с воркером.

При включённых обратных вызовах `TryGetThrottler` возвращает `nullptr`, только когда воркер подтвердил, что троттлера с таким именем нет. Если итоговый список троттлеров пуст, воркер использует `ProcessBatch`, а SDK возвращает `nullptr` без запроса к воркеру. С прежними версиями и при работе через gRPC воркер тоже использует `ProcessBatch`. Батчи без обращений к троттлерам продолжают работать. Оба метода поиска бросают исключение, если воркер не поддерживает обратные вызовы или поиск завершился ошибкой.

В режиме обратных вызовов `GetThrottlerOrThrow` и `TryGetThrottler` ждут ответа воркера. Сохраните указатель на троттлер между батчами, чтобы не повторять поиск. Каждая операция с троттлером выполняет отдельный обратный вызов. Только `Throttle(amount)` сразу возвращает future. Отмена этого future не прерывает другие вызовы в батче. В рамках одной попытки обработки батча допускается до 256 одновременных обратных вызовов. Длина имени троттлера ограничена 4096 байтами.

Для `Throttle`, `TryAcquire`, `TryAcquireAvailable`, `Acquire` и `Release` передавайте за один вызов `amount` от `0` до `UINT32_MAX` (4 294 967 295) включительно. SDK отклоняет значения вне этого диапазона до отправки обратного вызова и не разбивает запрос на части. В этом случае `Throttle` возвращает future с ошибкой, а остальные четыре метода бросают исключение.

Если `amount` положителен, воркер проверяет весь запрошенный объём по текущему балансу из `GetAvailable()`, даже если метод может выдать меньше квоты. Воркер отклоняет `Release`, если прибавление этого объёма поднимет баланс выше `INT64_MAX / 2`. Для остальных четырёх методов воркер отклоняет вызов, если вычитание объёма опустит баланс ниже `-(INT64_MAX / 2)`. При выходе за эти границы по-прежнему можно расходовать избыток квоты или погашать долг. Нулевой объём воркер передаёт троттлеру без проверки баланса.

Обращайтесь к троттлеру только во время обработки батча. Каждый вызов привязан к текущей попытке. У каждого `Throttle` свой `throttle_timeout` (по умолчанию `5m`), а все вызовы вместе ограничены оставшимся временем обработки батча. Когда попытка завершается, воркер отменяет незавершённые ожидания.

Выдача квоты не зависит от коммита эпохи. При потере ответа SDK автоматически не повторяет операцию изменения баланса. При повторном запуске батча код может снова израсходовать квоту.

## Метрики {#metrics}

Воркер собирает метрики companion вместе со своими: общий эндпоинт `/solomon_proxy` на мониторинговом порту воркера читает также `/metrics` companion. Для этого нужны включённый экспортёр метрик воркера и мониторинговый порт companion, `companion.monitoring_port`; при запуске через Vanilla он задаётся автоматически, см. [настройки портов](../devops/vanilla/initial-deploy.md#advanced-config). Все ряды companion имеют тег `flow_process=companion`.

Пользовательский код пишет метрики под теми же именами, что и в воркере:

- `IRuntimeInitContext::GetProfiler()` в process-функции пишет `yt.flow.worker.computation.*` с тегом `computation_id`.
- `TResourceContext::Profiler` ресурса, размещённого в companion, пишет `yt.flow.worker.resource.*` с тегом `resource`. Один экземпляр ресурса обслуживает все джобы процесса companion, поэтому его метрики не разделяются по джобам.

Тег `flow_process=companion` отделяет эти ряды от рядов воркера с теми же именами; продюсер сенсоров не может его переопределить.

Companion также сообщает собственные метрики `yt.flow.companion.*`. Метрики батчей имеют тег `computation_id`:

- `request.count`, `request.size`, `request.duration` и `request.cpu_time`: полученные батчи, их размер, время выполнения и процессорное время. `request.message_count`, `request.timer_count` и `request.visit_count`: число входных элементов в батче.
- `request.response.count`: результаты обработки батчей по `status`.
- `job.recreation.count`: батчи, которые передают описание джоба и заново создают джоб в этом процессе, например после перезапуска companion.
- `state.size` и `state.item_count`: стейты, переданные с батчами, с тегами `direction`, `state_type` и `state_name`.

`job.count` показывает число джобов в процессе, а `resource.execute.count` считает команды ресурсов по `command` и `status`. Метрики связи воркера с companion перечислены в разделе [Метрики на стороне воркера](../concepts/companion.md#worker-metrics).

Счётчики companion принадлежат процессу companion. После его перезапуска они начинаются с нуля, как счётчики воркера после перезапуска воркера; воркер передаёт ряды companion, не складывая их со своими. Если воркер повторяет батч, например после таймаута RPC, пользовательский код может обработать его ещё раз и учесть дважды.

## Исходный код и тесты {#source-and-tests}

- [SDK сервера companion]({{source-root}}/yt/yt/flow/library/cpp/companion/server).
- [Тесты регистрации]({{source-root}}/yt/yt/flow/library/cpp/companion/server/unittest/pipeline_ut.cpp) и [тесты конфигурации запуска]({{source-root}}/yt/yt/flow/library/cpp/companion/server/unittest/config_ut.cpp).
- [Интеграционный тест ресурсов]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/test_resource.py) и [общий сценарий жизненного цикла]({{source-root}}/yt/yt/flow/tests/companion/resource/common/companion_resource_test_base.py): значения зависимостей, динамические обновления и восстановление после перезапуска companion.
