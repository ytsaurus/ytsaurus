## Odin


Распространяется в виде docker-образа. Инструкция по установке доступна в [руководстве по установке Odin](https://ytsaurus.tech/docs/ru/admin-guide/install-odin).




**Релизы:**

{% cut "**0.0.11**" %}

**Дата релиза:** 2026-12-04


**Страница релиза:** [0.0.11](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.11)


**Docker-образ:** [0.0.11](https://github.com/orgs/ytsaurus/packages/container/odin-chart/1698914477?tag=0.0.11)


#### Новые возможности
- Новая проверка `gpu_sre_alerts` включена по умолчанию. Она сообщает об оповещениях планировщика `nodes_with_insufficient_resource_limits` и `manage_scheduling_segments`. Проверка `scheduler_alerts` больше не сообщает о `manage_scheduling_segments`. [86e18c6c8bdc1097b52136e4656f486b62f5560e]
- Для оповещения планировщика `nodes_without_pool_tree` добавлена отдельная проверка `scheduler_alerts_nodes_without_pool_tree`. Она включена по умолчанию. [f7c81422d1709fcf40eed2017bef512e233e378c]
- Проверки `proxy` и `oauth_health` отправляют запросы к HTTP-прокси по HTTPS, если адрес кластера в `config.odin.clusters[].proxy` начинается с `https://`. [cea0945f559f85f04f94157849c2ab2af4660469, 98717b1d8e6d1d5ea557bede290e174776cac6a6]
- В проверках `quorum_health` и `clock_quorum_health` появилась опция `monitoring_scheme` со значением по умолчанию `http`. Если порт мониторинга использует TLS, укажите `https`. [fe008c955af6d044f13c40675cb7b298065a3d86]
- Проверку `controller_agent_uptime` можно временно приглушить с помощью атрибута `mute_until` у узла `//sys/admin/odin/controller_agent_uptime`. До указанного времени при переподключении агента контроллера проверка показывает частичную доступность вместо полной недоступности. [08f6a7cadf85b03f07bcb2424882efbf68ee216c]
- Проверка `dynamic_table_replication` показывает недоступность, если список `preferred_sync_replica_clusters` в подсказке для репликатора кластера остаётся непустым в течение 24 часов. [778cb0986a94bacecee2ae00673893a0f997c397]

#### Исправления
- Проверка `query_tracker_alerts` пропускает заблокированные экземпляры Query Tracker. [e6387c2d7dcd22503028e60118e2e039ddd6a9ea]
- Если экземпляр агента очередей не успевает вернуть оповещения, проверка `queue_agent_alerts` показывает частичную доступность вместо того, чтобы завершиться с ошибкой. Новая опция `get_alerts_timeout` задаёт таймаут в миллисекундах. Значение по умолчанию — 15 000. [7a881b3723b3e5b676284e3f22bc04211ea1f198]
- Проверка `queue_agent_alerts` пропускает экземпляры с атрибутом `maintenance`. Она сообщает о недоступности агентов очередей, только если каждый экземпляр вышел из строя, заблокирован или находится на обслуживании. Раньше для этого было достаточно более половины экземпляров. [e5545dec7a881474225194178704c4442f6e3a09, f229005072dbaa37a3e2089a2331c800b5849161, bdface9bdfa5119a5ed79faa709549cbdb0092f1]
- Таймаут подключения в проверках `quorum_health` и `clock_quorum_health` увеличен с 5 до 15 секунд. [5aebcaa4baeb3a51bef037be7abb232f7cea87d2]
- Проверка `dynamic_table_replication` продолжает создавать реплицированные таблицы на метакластере, даже когда репликация отключена вручную. [661672e54fc50f37fba25af6c002ec52ac7a3a9c]

#### Безопасность
- Flask обновлён до версии 3.1.3, Werkzeug — до 3.1.9. [b130d9e4a6185b762016320d4ec88931a8cbf70a]
- Обновлённый `pprof` собран с помощью Go 1.27. [db33bd05db5c557b9415b4b2c122cd18f4c9a528]
- Из виртуального окружения Odin удалён `pip`. [08484906c03fd01477112fe3a8abeb820ae95746]

#### Несовместимые изменения
- Вместо проверки `scheduler_alerts_nodes_with_insufficient_resource_limits` теперь используется `gpu_sre_alerts`. Если в `values.yaml` переопределены настройки старой проверки, перенесите их в `gpu_sre_alerts`. В дашбордах и оповещениях замените метрику `yt_odin_scheduler_alerts_nodes_with_insufficient_resource_limits` на `yt_odin_gpu_sre_alerts`. [86e18c6c8bdc1097b52136e4656f486b62f5560e]
- Опция `choas_metaclusters` проверки `dynamic_table_replication` переименована в `chaos_metaclusters`. Если проверка включена, переименуйте опцию в `values.yaml`. [eafb5d0b71b5acf4639bc99a734bd694d65315a3]

{% endcut %}


{% cut "**0.0.10**" %}

**Дата релиза:** 2026-06-01


**Страница релиза:** [0.0.10](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.10)


**Docker-образ:** [0.0.10](https://github.com/orgs/ytsaurus/packages/container/odin-chart/907524343?tag=0.0.10)


#### Новые возможности:
- Добавлена генерация `PrometheusRule` для проверок Odin. Подробнее читайте в [документации](https://ytsaurus.tech/docs/ru/admin-guide/install-odin) [f38559d4b90d72d63efae09085895d9b86045767]
- Алерт о недостаточных ресурсах узлов выделен в отдельную проверку `scheduler_alerts_nodes_with_insufficient_resource_limits` [8cd9141d5012e949aa42d30dad1506cbb5157684]


{% endcut %}


{% cut "**0.0.9**" %}

**Дата релиза:** 2026-04-20


**Страница релиза:** [0.0.9](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.9)


**Docker-образ:** [0.0.9](https://github.com/orgs/ytsaurus/packages/container/odin-chart/810778603?tag=0.0.9)


#### Новые возможности
- Добавлены новые проверки Odin: `cypress_commands`, `read_static_table_commands`, `write_static_table_commands` [19f4319f81ebe8541cbbb1c2e90c3624f29c0a8e, 8d758f30284fb63c24aa1a4f354121db985ff1d3]

#### Исправления:
- Исправлены проблемы с привязкой IPv4/IPv6 dual-stack [545338d48c649f9248fb9fd4a131297771410c60]

#### Критические изменения
- Значение `host: "::"` больше недействительно. Чтобы принимать соединения на всех интерфейсах, используйте `host: "*"`. Если вы не переопределяли параметр `host` в вашем `values.yaml`, никаких действий не требуется [545338d48c649f9248fb9fd4a131297771410c60]
- Параметр `config.webservice.debug` удалён из `values.yaml` [545338d48c649f9248fb9fd4a131297771410c60]


{% endcut %}


{% cut "**0.0.8**" %}

**Дата релиза:** 2026-03-23


**Страница релиза:** [0.0.8](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.8)


**Docker-образ:** [0.0.8](https://github.com/orgs/ytsaurus/packages/container/odin-chart/752466721?tag=0.0.8)


#### Исправления
- Исправлена проблема с созданием одноразовых сокетов [c0d18d14808f9e086ba0b2d568f26174d9387fb9]
- Исправлено некорректное поведение `check_virtual_map_size` при неудачных проверках Odin [399dcfe92e222fe2fae5a963323e81a511f18510]
- Исправлены множественные проблемы в проверках виртуальных карт Odin [3e812ec48ba2016e1d73a8db7c2c9b1601517b66, c37a2a70c6e55e62348bec5cbf07d54375129498, ca3698d07e7ddac28194cbc2e69f8ff583018c50]
- Добавлены повторные попытки при исключениях `all writes disabled` во время записи в хранилище, чтобы предотвратить перезапуски Odin, вызванные перегрузкой бандлов таблет-селлов [178f0a3df344e341ad420c479a3e06fad131e9d6]
- Исправлен недостаточный таймаут для проверки Odin `stuck_missing_part_chunks` [9eca40a6f830a144023544ccd5b0bb07cb6d046b]


{% endcut %}


{% cut "**0.0.7**" %}

**Дата релиза:** 2026-02-02


**Страница релиза:** [0.0.7](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.7)


**Docker-образ:** [0.0.7](https://github.com/orgs/ytsaurus/packages/container/odin-chart/667861164?tag=0.0.7)


#### Исправления
- Исправлена проверка `Missing Part Chunks`
- Проверка `Quorum Missing Chunks` включена по умолчанию
- Проверка `Inconsistently Placed Chunks` включена по умолчанию


{% endcut %}


{% cut "**0.0.6**" %}

**Дата релиза:** 2026-01-26


**Страница релиза:** [0.0.6](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.6)


**Docker-образ:** [0.0.6](https://github.com/orgs/ytsaurus/packages/container/odin-chart/657705318?tag=0.0.6)


#### Новые возможности
- Добавлена проверка `system_quotas_yt_job_logs`
- Добавлены проверки Odin для сэмплов чанков

#### Исправления
- Исправлена проверка `tmp_node_count` при отсутствии директории
- Исправлена неспособность перезапуска сразу после аварийного завершения
- Исправлено неверное имя атрибута в `queue_agent_alerts`


{% endcut %}


{% cut "**0.0.5**" %}

**Дата релиза:** 2025-11-19


**Страница релиза:** [0.0.5](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/odin/0.0.5)


**Docker-образ:** [0.0.5](https://github.com/orgs/ytsaurus/packages/container/odin-chart/582216203?tag=0.0.5)


Мы рады сообщить о первом публичном релизе **Odin** — сервиса мониторинга для кластеров YTsaurus.

Пошаговая инструкция по установке доступна здесь: [Руководство по развёртыванию Odin](https://ytsaurus.tech/docs/ru/admin-guide/install-odin)

{% endcut %}
