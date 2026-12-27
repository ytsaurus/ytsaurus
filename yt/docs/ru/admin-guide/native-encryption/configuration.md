---
metadata:
    - property: 'og:title'
      content: 'Параметры и примеры настройки TLS'
    - property: 'og:description'
      content: 'Параметры TLS для компонентов кластера {{product-name}} и оператора Kubernetes, совместимость режимов и примеры конфигураций.'
    - property: 'og:type'
      content: 'article'
    - property: 'og:url'
      content: 'https://ytsaurus.tech/docs/ru/admin-guide/native-encryption/configuration'
    - property: 'article:tag'
      content: 'admin-guide/native-encryption'
    - property: 'article:modified_time'
      content: '2026-03-30T17:00:00+03:00'
    - property: 'article:author'
      content: 'Захар Телух'
---

# Параметры и примеры настройки TLS

Для включения шифрования необходимо настроить соответствующие параметры в конфигурации компонентов кластера. Ниже приведены доступные параметры и сценарии их применения.

## Параметры конфигурации {#configuration-parameters}

Шифрование настраивается через параметры `bus_client` и `bus_server` в конфигурации каждого компонента:

#|
||::{halign="center" valign="center"} **Параметр**|::{halign="center" valign="center"} **Описание**||
|| `encryption_mode` {#encryption_mod}| Режим шифрования:
- `disabled` — шифрование отключено. Если другая сторона требует шифрование (`required`), соединение не будет установлено;
- `optional` — шифрование по запросу. Соединение будет с шифрованием, если у другой стороны режим `required`;
- `required` — обязательное шифрование. Если у другой стороны режим `disabled`, соединение завершится ошибкой. ||
|| `verification_mode` | Режим проверки сертификатов:
- `none` — аутентификация другой стороны не выполняется;
- `ca` — другая сторона аутентифицируется по CA файлу (проверяется, что сертификат подписан доверённым CA);
- `full` — другая сторона аутентифицируется по CA и по соответствию сертификата имени хоста (самый строгий режим). ||
|| `cipher_list` | Набор шифров через двоеточие. Пример: `"AES128-GCM-SHA256:PSK-AES128-GCM-SHA256"` ||
|| `ca` | CA сертификат или путь к файлу. Пример: `{ "file_name" = "/etc/yt/certs/ca.pem" }` ||
|| `cert_chain` | Сертификат или путь к файлу. Пример: `{ "file_name" = "/etc/yt/certs/cert.pem" }` ||
|| `private_key` | Приватный ключ или путь к файлу. Пример: `{ "file_name" = "/etc/yt/certs/key.pem" }` ||
|| `load_certs_from_bus_certs_directory` | Загружать сертификаты из директории с bus сертификатами. При значении `true` параметры `ca`, `cert_chain`, `private_key` интерпретируются как имена файлов, а не пути. Удобно для внешних кластеров. ||
|#

## Совместимость режимов шифрования {#encryption-modes-compatibility}

При установке соединения [клиент и сервер согласуют шифрование](index.md#encryption-decision). Результат зависит от сочетания значений [`encryption_mode`](#configuration-parameters) для `bus_client` и `bus_server`:

#|
||::{halign="center" valign="center"} **Клиент**|::{halign="center" valign="center"} **Сервер**|::{halign="center" valign="center"} **Результат**||
|| `disabled` | `disabled` | Соединение без шифрования ||
|| `disabled` | `optional` | Соединение без шифрования ||
|| `disabled` | `required` | Ошибка соединения ||
|| `optional` | `disabled` | Соединение без шифрования ||
|| `optional` | `optional` | Соединение без шифрования ||
|| `optional` | `required` | Соединение с шифрованием ||
|| `required` | `disabled` | Ошибка соединения ||
|| `required` | `optional` | Соединение с шифрованием ||
|| `required` | `required` | Соединение с шифрованием ||
|#

## Компоненты для настройки {#components-list}

Шифрование можно настроить для следующих компонентов кластера:

- controller_agent
- data_node
- discovery
- exec_node
- master
- master_cache
- proxy
- rpc_proxy
- scheduler
- tablet_node
- timestamp_provider
- clock_provider
- qt
- yql_agent

Так же шифрование можно настроить и с внешними компонентами кластера, такими как SPYT и CHYT.

{% note info %}

Для работы с TLS в CHYT требуется:

- CHYT версии не ниже 2.17

- Strawberry версии не ниже 0.0.14 

{% endnote %}


### Интеграция с CHYT

В отличие от других компонентов, CHYT запускается внутри [vanilla-операции](../../user-guide/data-processing/operations/vanilla.md) {{product-name}}, поэтому сертификаты передаются особым образом:

- Strawberry читает сертификаты из файлов, указанных в её конфигурации.
- Конфигурация `cluster-connection` с параметрами `bus_client`/`bus_server` берётся из Кипариса для определения режима шифрования и параметров подключения к компонентам кластера.
- Все настройки безопасности, включая сертификаты и параметры шифрования, передаются в операцию через механизм [secure_vault](*secure_vault).
- При изменении сертификатов Strawberry вычисляет хеш новых данных и, обнаружив изменения, автоматически перезапускает операцию для применения обновлённых настроек.

Механизм `secure_vault` позволяет безопасно передать в операции сертификаты и ключи, но при этом он не отображает их в открытом виде. Конфигурация `cluster-connection` содержит все необходимые настройки для установки защищённых соединений между CHYT и другими компонентами кластера, включая режимы шифрования (`encryption_mode`) и проверки сертификатов (`verification_mode`).

## Настройки оператора Kubernetes

### Параметры TLS в спецификации оператора {#k8s-tls-parameters}

#|
||::{halign="center" valign="center"} **Параметр**|::{halign="center" valign="center"} **Описание**||
|| `caBundle` | Ссылка на секрет с CA сертификатом для проверки ||
|| `tlsSecret` | Секрет с серверным сертификатом (тип kubernetes.io/tls) ||
|| `tlsClientSecret` | Секрет с клиентским сертификатом для mTLS ||
|| `tlsRequired` | Требовать обязательное шифрование (`true`/`false`) ||
|| `tlsInsecure` | Отключить проверку клиентских сертификатов (`true`/`false`) ||
|| `tlsPeerAlternativeHostName` | Имя хоста для проверки в сертификате ||
|#

### Режимы работы TLS {#k8s-tls-modes}

В зависимости от значений `tlsRequired` и `tlsInsecure` формируются разные режимы работы TLS:

#|
|| **tlsRequired** | **tlsInsecure** | **Описание** | **server** | **client** ||
|| `false` | `true` | Шифрование отключено, компоненты общаются в открытом виде | `EO-VN` | `EO-VN` ||
|| `false` | `false` | TLS включён, но не обязателен. Клиент проверяет сертификат сервера, но сервер не требует TLS | `EO-VN` | `ER-VF` ||
|| `true` | `true` | Шифрование включено, но сервер не проверяет сертификат клиента (одностороннее шифрование) | `ER-VN` | `ER-VF` ||
|| `true` | `false` | Шифрование включено, обе стороны проверяют сертификаты друг друга (взаимная проверка) | `ER-VF` | `ER-VF` ||
|#

**Расшифровка:**
- `EO` – Encryption Optional (шифрование опционально)
- `ER` – Encryption Required (шифрование обязательно)
- `VN` – Verification None (проверка сертификатов отключена)
- `VF` – Verification Full (полная проверка сертификатов)

## Примеры конфигураций {#configuration-examples}

В примерах ниже показаны конфигурации TLS для взаимной и односторонней проверки сертификатов. Как применить их к компонентам кластера {{product-name}}, см. в статье [Включить шифрование](enable.md).

### Взаимная проверка сертификатов (mTLS) {#example-mtls}

Конфигурация для максимального уровня безопасности с проверкой сертификатов обеих сторон:

{% cut "Пример конфигурации mTLS" %}

```yaml
# Клиентская часть
bus_client:
  encryption_mode: required
  verification_mode: full
  ca:
    file_name: /etc/yt/certs/ca.pem
  cert_chain:
    file_name: /etc/yt/certs/client.pem
  private_key:
    file_name: /etc/yt/certs/client.key

# Серверная часть
bus_server:
  encryption_mode: required
  verification_mode: full
  ca:
    file_name: /etc/yt/certs/ca.pem
  cert_chain:
    file_name: /etc/yt/certs/server.pem
  private_key:
    file_name: /etc/yt/certs/server.key
```

{% endcut %}

### Одностороннее шифрование {#example-one-way}

Конфигурация, где только клиент проверяет сертификат сервера:

{% cut "Пример односторонней проверки" %}

```yaml
# Клиентская часть
bus_client:
  encryption_mode: required
  verification_mode: ca
  ca:
    file_name: /etc/yt/certs/ca.pem

# Серверная часть
bus_server:
  encryption_mode: required
  verification_mode: none
  cert_chain:
    file_name: /etc/yt/certs/server.pem
  private_key:
    file_name: /etc/yt/certs/server.key
```

{% endcut %}

[*secure_vault]: Защищённое хранилище секретов операции.
