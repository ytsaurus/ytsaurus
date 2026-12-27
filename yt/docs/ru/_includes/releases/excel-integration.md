## Excel-integration
Релизные заметки для этого компонента.

**Релизы:**

{% cut "**0.0.2**" %}

**Дата релиза:** 2026-12-04


**Страница релиза:** [0.0.2](https://github.com/ytsaurus/ytsaurus-excel-integration/releases/tag/docker/excel/0.0.2)


**Helm-чарт:** [0.0.2](https://github.com/orgs/ytsaurus/packages/container/ytsaurus-excel-chart/1697320089?tag=0.0.2)


#### Новые возможности

- Экспортёр: API экспорта принимают необязательный параметр `types`, по умолчанию `true`. При `types=false` строка типов YT не записывается, а данные начинаются со строки 2 ([#7](https://github.com/ytsaurus/ytsaurus-excel-integration/pull/7)).
- Экспортёр и загрузчик: в конфигурации кластера есть опция `use_tls`, которая включает TLS для подключений к кластеру ([#5](https://github.com/ytsaurus/ytsaurus-excel-integration/pull/5)).

#### Исправления

- Экспортёр: строки, превышающие ограничение ячейки Excel, обрезаются по символам, а не по байтам, поэтому символ UTF-8 больше не обрезается наполовину.
- Загрузчик: форматирование ячеек игнорируется при чтении имён и типов столбцов из строк заголовков.

#### Безопасность

- Образы собраны с использованием Go 1.27.4. Зависимости Go обновлены, включая `golang.org/x/crypto`, `golang.org/x/net`, `golang.org/x/text` и `excelize`. Это устраняет известные уязвимости критического и высокого уровня, обнаруженные в образах версии 0.0.1.


{% endcut %}


{% cut "**0.0.1**" %}

**Дата релиза:** 2026-01-23

**Страница релиза:** [0.0.1](https://github.com/ytsaurus/ytsaurus-excel-integration/releases/tag/docker/excel/0.0.1)

**Helm-чарт:** [0.0.1](https://github.com/orgs/ytsaurus/packages/container/ytsaurus-excel-chart/679171832?tag=0.0.1)

Мы рады сообщить о первом публичном релизе Helm-чарта YTsaurus Excel Integration.

Ознакомьтесь с руководством по установке: [Excel integration](https://ytsaurus.tech/docs/ru/admin-guide/install-excel)

{% endcut %}
