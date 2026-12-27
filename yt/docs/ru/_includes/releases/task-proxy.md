## Task-прокси


Заметки о релизах этого компонента.




**Релизы:**

{% cut "**0.7.1**" %}

**Дата релиза:** 2026-12-04


**Страница релиза:** [0.7.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.7.1)


**Helm-чарт:** [0.7.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1699057489?tag=0.7.1)


#### YTsaurus Task-прокси 0.7.1

В этом релизе обновлены инструменты Go и зависимости сервера для устранения уязвимостей.

- Сервер собирается с помощью Go `1.27.4`. В модуле Go минимальной версией Go теперь указана `1.26.0`.
- gRPC обновлён до версии `1.83.2`. Также обновлены зависимости `golang.org/x`, зависимости управляющего компонента Envoy на Go и Protobuf.

[Обновление зависимостей и инструментов (#21)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/21) · [Полный список изменений](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.7.0...release/0.7.1)


{% endcut %}


{% cut "**0.7.0**" %}

**Дата релиза:** 2026-12-04


**Страница релиза:** [0.7.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.7.0)


**Helm-чарт:** [0.7.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1697605742?tag=0.7.0)


#### YTsaurus Task-прокси 0.7.0

#### Что изменилось

- Задайте предельное время всей проверки авторизации Envoy с помощью `timeouts.authCheckTimeout` (по умолчанию `800ms`). Для каждого лёгкого вызова SDK YTsaurus, включая повторные попытки, задайте таймаут с помощью `timeouts.ytLightRequestTimeout` (по умолчанию `10s`). Значения по умолчанию применяются и при обновлении с помощью `helm upgrade --reuse-values`.
- Метрики запросов на авторизацию по пользователям по умолчанию отключены. Чтобы включить их, используйте `monitoring.userRequestMetricsEnabled`. Счётчик `yt_task_proxy_user_requests_total` учитывает запросы с подтверждённым логином YTsaurus и группирует их по статусу кеша и результату авторизации, включая отказы. По умолчанию неактивные временные ряды удаляются через 24 часа. Чтобы ограничить число отслеживаемых логинов на реплику, задайте `monitoring.userRequestMaxUsers`. Пока лимит исчерпан, запросы с других логинов учитываются в счётчике `yt_task_proxy_user_requests_overflow_total`.

#### Рекомендации по обновлению

- Если задан параметр `monitoring.enabled`, ServiceMonitor или VMServiceScrape из чарта теперь собирает метрики с внутреннего сервиса `<release>-metrics` типа ClusterIP. Для выбора имени Helm-релиза используйте метку Prometheus `job`. Обновите собственные цели сбора метрик и запросы, которые используют прежнюю метку `service`.
- Перед включением метрик по пользователям разрешите прямой доступ к порту `9102` пода только доверенным сборщикам метрик и ограничьте доступ к системе мониторинга. На этом порту сервис выдаёт логины YTsaurus и принимает запросы без аутентификации.

[Полный список изменений](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.6.0...release/0.7.0)

[Таймауты авторизации (#17)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/17) · [Метрики по пользователям (#20)](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/20)


{% endcut %}


{% cut "**0.6.0**" %}

**Дата релиза:** 2026-10-13


**Страница релиза:** [0.6.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.6.0)


**Helm-чарт:** [0.6.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1421845780?tag=0.6.0)


#### YTsaurus Task-прокси 0.6.0

В этом релизе повышена устойчивость обнаружения сервисов при временных сбоях API YTsaurus.

#### Что изменилось

- При временном сбое запросов к YTsaurus сохраняются последние успешно обнаруженные маршруты операции.
- Частичные результаты обнаружения не передаются в Envoy, данные авторизации или таблицу YTsaurus `services`.
- Если обнаружение для одной операции завершается сбоем, обновление исправных операций продолжается.
- Кешированные маршруты корректно удаляются, если операция исчезает, отключается, становится недействительной или не имеет активных сервисов.
- Улучшена пагинация выполняющихся операций: используется маркер YTsaurus `Incomplete`, а также проверяется продвижение курсора.
- Отменённый проход обнаружения не заменяет последнее полное состояние.

#### Примечания по обновлению

Релиз обратно совместим и не требует изменений конфигурации или миграций.

**Полный список изменений:** [`release/0.5.0...release/0.6.0`](https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release%2F0.5.0...release%2F0.6.0)

**Связанное изменение:** [#15](https://github.com/ytsaurus/ytsaurus-task-proxy/pull/15)

{% endcut %}


{% cut "**0.5.0**" %}

**Дата релиза:** 2026-09-23


**Страница релиза:** [0.5.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.5.0)


**Helm-чарт:** [0.5.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1286202965?tag=0.5.0)


#### Что изменилось
* Добавлен явный протокол WebSocket для сервисов задач участником @wo1f в https://github.com/ytsaurus/ytsaurus-task-proxy/pull/14

#### Новые участники
* Первый вклад @wo1f внесён в https://github.com/ytsaurus/ytsaurus-task-proxy/pull/14

**Полный список изменений**: https://github.com/ytsaurus/ytsaurus-task-proxy/compare/release/0.4.1...release/0.5.0

{% endcut %}



{% cut "**0.4.1**" %}

**Дата релиза:** 2026-08-10


**Страница релиза:** [0.4.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.4.1)


**Helm-чарт:** [0.4.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1116607758?tag=0.4.1)


исправлены скрипты сборки

{% endcut %}


{% cut "**0.4.0**" %}

**Дата релиза:** 2026-08-10


**Страница релиза:** [0.4.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.4.0)


#### Добавлено

- Метрики Prometheus для обнаружения сервисов, запросов YTsaurus и авторизации.
- Поддержка Helm для `ServiceMonitor` / `VMServiceScrape` и правила оповещений для Prometheus или VictoriaMetrics.
- Кеширование результатов авторизации с настраиваемыми TTL, ёмкостью, параллелизмом запросов к бэкенду и упреждающим обновлением.
- Дашборд Grafana для метрик авторизации.
- Глобальные настройки тайм-аутов Task-прокси:
   - `timeouts.connectTimeoutSeconds`
   - `timeouts.routeTimeoutSeconds`
   - `timeouts.streamIdleTimeoutSeconds`
- Переопределения аннотации `task_proxy` для каждой операции:
   - `route_timeout_seconds`
   - `stream_idle_timeout_seconds`
- Документация по формату аннотации `task_proxy` и переопределениям тайм-аутов.

#### Изменено

- Улучшены логирование и метрики ошибок инфраструктуры авторизации и обнаружения сервисов.
- Добавлены повторные попытки HTTP-запросов к YTsaurus.
- Helm теперь поддерживает явное значение `ytProxy`; если оно не указано, используется сервис HTTP-прокси в пространстве имён релиза.
- Теги образов в конфигурации Helm-чарта теперь необязательны.

#### Примечания по миграции

- Для развёртываний отдельного бинарного файла `--namespace` заменён обязательным флагом `--yt-proxy`.
- Развёртывания Helm остаются совместимыми: оставьте `ytProxy` пустым, чтобы сохранить автоматически сгенерированный адрес прокси.

{% endcut %}


{% cut "**0.3.0**" %}

**Дата релиза:** 2026-03-23


**Страница релиза:** [0.3.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.3.0)


**Helm-чарт:** [0.3.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/752333866?tag=0.3.0)


Добавлена маршрутизация на основе тройки `operationID/alias, taskName, service` как альтернатива хешу (8-значная шестнадцатеричная строка, например `645236d8`).

Если у операции есть алиас, его можно использовать в домене: `<operationAlias>-<taskName>-<service>.<baseDomain>`, что удобно для открытия в браузере через UI. Для этого достаточно указать алиас операции, например для standalone-кластера SPYT или прямой отправки.

Это также поддерживается в заголовках: можно использовать старый вариант `x-yt-taskproxy-id: 645236d8` или новый, указывая значения из тройки в заголовках `x-yt-taskproxy-operation-id: <operationID>`, `x-yt-taskproxy-task-name: <taskName>`, `x-yt-taskproxy-service: <service>`. Если у операции есть алиас, вместо заголовка с ID операции можно использовать `x-yt-taskproxy-operation-alias: <operationAlias>`.

Обратите внимание, что алиасы операций, имена задач и сервисов должны соответствовать регулярному выражению `[a-z0-9_]{1,30}$`, чтобы избежать проблем при использовании тройки в домене.

{% endcut %}


{% cut "**0.2.3**" %}

**Дата релиза:** 2026-02-16


**Страница релиза:** [0.2.3](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.3)


**Helm-чарт:** [0.2.3](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/688915103?tag=0.2.3)


Изменено имя сервиса rest api мастера SPYT (просто `rest`, чтобы избежать использования дефисов для более стабильных FQDN).

{% endcut %}


{% cut "**0.2.2**" %}

**Дата релиза:** 2026-02-16


**Страница релиза:** [0.2.2](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.2)


**Helm-чарт:** [0.2.2](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/688652887?tag=0.2.2)


Автообнаружение сервиса restAPI мастера standalone-кластера SPYT.

{% endcut %}


{% cut "**0.2.1**" %}

**Дата релиза:** 2026-02-04


**Страница релиза:** [0.2.1](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.1)


**Helm-чарт:** [0.2.1](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/670837677?tag=0.2.1)


Поддержка заголовка `x-yt-taskproxy-id` как альтернативы доменной маршрутизации.

{% endcut %}


{% cut "**0.2.0**" %}

**Дата релиза:** 2026-01-29


**Страница релиза:** [0.2.0](https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.2.0)


**Helm-чарт:** [0.2.0](https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/662319261?tag=0.2.0)


Начальная версия task proxy для YTsaurus.

{% endcut %}

