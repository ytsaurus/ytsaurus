---
metadata:
    - property: 'og:title'
      content: 'Как устроено шифрование'
    - property: 'og:description'
      content: 'Как компоненты кластера {{product-name}} согласуют шифрование внутреннего трафика по TLS.'
    - property: 'og:type'
      content: 'article'
    - property: 'og:url'
      content: 'https://ytsaurus.tech/docs/ru/admin-guide/native-encryption/'
    - property: 'article:tag'
      content: 'admin-guide/native-encryption'
    - property: 'article:modified_time'
      content: '2026-03-30T17:00:00+03:00'
    - property: 'article:author'
      content: 'Захар Телух'
---

# Как устроено шифрование

{{product-name}} поддерживает шифрование внутреннего трафика между компонентами кластера с использованием TLS. Порядок включения описан в статье [Включить шифрование](enable.md).

## Обзор {#overview}

Все компоненты кластера {{product-name}} — мастера, узлы данных, прокси и планировщики — общаются между собой по внутреннему нативному RPC-протоколу. По умолчанию данные передаются в открытом виде, что подходит для доверённых сетей. Если вы работаете в публичной сети или требуется защита конфиденциальных данных, используйте шифрование трафика.

{{product-name}} поддерживает [два режима](configuration.md#configuration-examples) защиты соединений:

- [Взаимная аутентификация (mTLS)](configuration.md#example-mtls) — обе стороны проверяют сертификаты друг друга
- [Одностороннее шифрование](configuration.md#example-one-way) — клиент проверяет подлинность сервера

Механизм ротации сертификатов позволяет обновлять их без остановки сервисов. При развёртывании в Kubernetes можно использовать cert-manager для [автоматической ротации сертификатов](enable.md#k8s-cert-rotation).

{% note info %}

Возможность шифрования в нативном протоколе доступна начиная с версии {{product-name}} 25.2.

{% endnote %}

## Архитектура шифрования {#architecture}

Чтобы правильно настроить шифрование, важно понимать, как устроено взаимодействие компонентов в кластере {{product-name}}. Ниже рассмотрена архитектура транспортного уровня и процесс установки защищённого соединения.

### Что такое уровень bus {#what-is-bus-layer}

`bus` — это транспортный уровень {{product-name}}, который обеспечивает передачу сообщений между компонентами: планировщиком, прокси, дата-нодами и т.д. `bus` работает с сообщениями, что позволяет чётко определять их размер, в отличие от обычного TCP, который работает с потоком байт.

<div class="mermaid-diagram-compact">

```mermaid
%%{init: {'theme':'base', 'themeVariables': { 'fontSize': '11px', 'fontFamily': 'Arial', 'primaryColor': '#fff3e0', 'primaryTextColor': '#000', 'primaryBorderColor': '#000', 'lineColor': '#000', 'secondaryColor': '#e8f5e8', 'tertiaryColor': '#f3e5f5' }, 'sequence': { 'autonumber': false } }}%%
sequenceDiagram
    participant RPC as RPC
    participant Bus as Bus
    participant TCP as TCP

    Note over RPC: Создает protobuf сообщение
    rect rgb(255, 243, 224)
    RPC->>Bus: Передает сообщение как набор байт
    end
    rect rgb(232, 245, 232)
    Bus->>Bus: Определяет размер сообщения
    end
    rect rgb(232, 245, 232)
    Bus->>TCP: Отправляет байты через TCP
    end
    rect rgb(232, 245, 232)
    TCP->>TCP: Передача по сети
    end
    rect rgb(232, 245, 232)
    TCP->>Bus: Получает байты
    end
    rect rgb(232, 245, 232)
    Bus->>Bus: Дожидается полного сообщения<br/>по известному размеру
    end
    rect rgb(255, 243, 224)
    Bus->>RPC: Передает собранное сообщение
    end
    Note over RPC: Обрабатывает protobuf сообщение
```

</div>

Над уровнем `bus` работает RPC-слой, который собирает из переданных байт protobuf-сообщения, а под уровнем `bus` находится TCP для сетевой передачи данных. Bus-слой точно знает размер каждого сообщения и дожидается получения всех байт перед передачей наверх.


На схеме ниже показано взаимодействие компонентов кластера {{product-name}} между собой и с внешними клиентами. Шифрование трафика настраивается и происходит исключительно внутри кластера — между его компонентами (например, HTTP Proxy, Master Server, Data Nodes). Тип внешнего клиента не влияет на шифрование: это может быть обычный HTTP-клиент, CHYT, SPYT или любой другой сервис. Полный список компонентов, поддерживающих шифрование, см. в разделе [Компоненты для настройки](configuration.md#components-list).


![](../../../_images/encryption-diagram.svg)

Каждый компонент (мастер, планировщик, дата-нода и др.) выступает одновременно в двух ролях:

- `bus_client` — инициирует исходящие соединения к другим компонентам.
- `bus_server` — принимает входящие соединения от других компонентов.

Например, когда HTTP Proxy запрашивает данные у Master Server:

- HTTP Proxy выступает как `bus_client` (инициатор соединения)
- Master Server выступает как `bus_server` (принимающая сторона)

При этом тот же Master Server может одновременно выступать как `bus_client` при обращении к другим компонентам кластера.

### Процесс установки защищённого соединения {#secure-connection-process}

Установка шифрованного соединения между компонентами происходит в несколько этапов:

1. Установка TCP соединения — клиент и сервер устанавливают обычное TCP соединение;
1. Обмен рукопожатиями (Handshake) — клиент отправляет свой Handshake серверу, затем сервер отправляет свой Handshake клиенту;
1. Решение о шифровании — каждая сторона узнает из Handshake противоположной стороны, нужно ли устанавливать SSL соединение;
1. Обмен SslAck — если шифрование требуется, клиент и сервер обмениваются пакетами SslAck фиксированного размера;
1. Переключение в SSL режим — после обмена SslAck стороны переключаются на использование SSL библиотеки.

<div class="mermaid-diagram-compact">

```mermaid
%%{init: {'theme':'base', 'themeVariables': { 'fontSize': '5px', 'fontFamily': 'Arial', 'primaryColor': '#fff3e0', 'primaryTextColor': '#000', 'primaryBorderColor': '#000', 'lineColor': '#000', 'secondaryColor': '#e8f5e8', 'tertiaryColor': '#f3e5f5' }, 'sequence': { 'autonumber': false } }}%%
sequenceDiagram
    participant C as Клиент<br/>(bus_client)
    participant S as Сервер<br/>(bus_server)

    Note over C,S: Установка TCP
    rect rgb(255, 243, 224)
    C->>S: TCP соединение
    end

    Note over C,S: Обмен Handshake
    rect rgb(255, 243, 224)
    C->>S: Handshake клиента
    end
    rect rgb(255, 243, 224)
    S->>C: Handshake сервера
    end

    Note over C,S: Решение о шифровании
    rect rgb(232, 245, 232)
    C->>C: Анализ Handshake сервера
    end
    rect rgb(232, 245, 232)
    S->>S: Анализ Handshake клиента
    end

    Note over C,S: Обмен SslAck
    rect rgb(255, 243, 224)
    C->>S: SslAck
    end
    rect rgb(255, 243, 224)
    S->>C: SslAck
    end

    Note over C,S: SSL режим
    rect rgb(255, 243, 224)
    C->>S: Данные через TLS
    end
    rect rgb(255, 243, 224)
    S->>C: Данные через TLS
    end
```

</div>


**Handshake** — это protobuf-сообщение, которым обмениваются компоненты сразу после установки TCP-соединения. Оно содержит:

- `encryption_mode` — требования к шифрованию (`disabled`/`optional`/`required`)
- `verification_mode` — требования к проверке сертификатов (`none`/`ca`/`full`)

Ключевые особенности Handshake:

- Размер может меняться — поскольку это protobuf, размер сообщения может изменяться при добавлении новых полей.
- Строгая последовательность — сначала клиент отправляет свой Handshake, сервер его получает и только потом отправляет свой.
- Принятие решения — каждая сторона анализирует Handshake противоположной стороны и свою конфигурацию для решения о включении шифрования.

### Принятие решения о шифровании {#encryption-decision}

Каждая компонента принимает решение о шифровании на основе:

- своей конфигурации (`encryption_mode`, `verification_mode`);
- конфигурации противоположной стороны (из Handshake).

Если хотя бы одна сторона настроена на `required`, а другая на `disabled`, соединение не будет установлено. Результаты для остальных сочетаний приведены в [таблице совместимости режимов](configuration.md#encryption-modes-compatibility).

## Производительность {#performance}

Шифрование увеличивает нагрузку на CPU и может незначительно снизить производительность. По результатам тестирования:

- нагрузка на CPU увеличивается на 5-15% в зависимости от типа операций;
- пропускная способность снижается на 3-10%;
- задержка увеличивается на 1-5 мс.

<style>
.mermaid-diagram {
  max-width: 800px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram svg {
  max-width: 120% !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
}

.mermaid-diagram-compact {
  max-width: 800px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram-compact svg {
  max-width: 140% !important;
  max-height: 700px !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
  transform: scaleX(1) scaleY(1);
  transform-origin: center;
}

.mermaid-diagram-small {
  max-width: 700px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram-small svg {
  max-width: 100% !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
  transform: scale(1);
  transform-origin: center;
}
</style>
