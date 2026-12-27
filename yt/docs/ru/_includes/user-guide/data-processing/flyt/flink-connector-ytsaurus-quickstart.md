# Быстрый старт с Apache Flink Connector {{product-name}}

В этом руководстве вы подготовите окружение для работы с {{product-name}} и Apache Flink, а затем запустите первую джобу, которая записывает данные в динамическую таблицу {{product-name}}.

## 1. Установите кластер {{product-name}} {#quick-start-install-ytsaurus}

Этот шаг можно пропустить, если кластер уже существует.

Для локальной разработки и тестирования рекомендуется воспользоваться официальной документацией по {% if audience == "public" %}[установке кластера {{product-name}} через Kind](../../../../overview/try-yt.md){% else %}[установке кластера {{product-name}} через Kind](https://ytsaurus.tech/docs/ru/overview/try-yt){% endif %}. Для продакшн процессов следуйте [руководству администратора {{product-name}}](../../../../admin-guide/install-ytsaurus.md).

{% note info %}

`flink-connector-ytsaurus` использует {% if audience == "public" %}[Java-клиент {{product-name}}](../../../../api/java/examples.md){% else %}[Java-клиент {{product-name}}](https://ytsaurus.tech/docs/ru/api/java/examples){% endif %}. Перед началом работы уточните, какой адрес прокси требуется указать в параметре `proxy` для вашего окружения.

{% endnote %}

## 2. Установите кластер Apache Flink {#quick-start-install-flink}

Установите кластер Apache Flink версии `{{flink-version}}` или `{{flink-2-version}}`, следуя официальной документации: [Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink) или [Flink 2.3](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/getting-started/local_installation/). Для Apache Flink `{{flink-version}}` используйте коннектор версии 1.x, для Apache Flink `{{flink-2-version}}` — версии 2.x.

## 3. Установите Flink Connector {{product-name}} в кластер Apache Flink {#quick-start-install-connector}

Соберите коннектор из исходного кода (см. [Building from Source](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus#build-steps)) или скачайте его из [репозитория Maven](https://central.sonatype.com/artifact/tech.ytsaurus.flyt.connectors.ytsaurus/flink-connector-ytsaurus). После сборки или загрузки поместите полученный jar-файл в директорию `${FLINK_ROOT}/lib`.

## 4. Измените порт Flink Web UI {#quick-start-change-flink-port}

Откройте файл `conf/config.yaml` и измените параметр `rest.port` с `8081` на `8083`, чтобы избежать конфликта портов с {{product-name}}.

## 5. Запустите кластер Apache Flink с Flink SQL Client {#quick-start-start-flink}

Запустите кластер Apache Flink:
```bash
./bin/start-cluster.sh
```

Запустите Flink SQL Client:
```bash
./bin/sql-client.sh
```

## 6. Запустите демо-джобу {#quick-start-run-demo-job}

1. Создайте источник Datagen:

   ```sql
   CREATE TABLE simple_datagen_source (
       id BIGINT,
       name STRING,
       age INT,
       salary DOUBLE,
       is_active BOOLEAN,
       created_at TIMESTAMP(3)
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '50',
       'number-of-rows' = '1000',
       'fields.id.kind' = 'sequence',
       'fields.id.start' = '1',
       'fields.id.end' = '100000',
       'fields.name.length' = '20',
       'fields.age.min' = '22',
       'fields.age.max' = '65',
       'fields.salary.min' = '30000.0',
       'fields.salary.max' = '150000.0'
   );
   ```

2. Создайте приёмник {{product-name}}:

   ```sql
   CREATE TABLE ytsaurus_simple_sink (
       id BIGINT,
       name STRING,
       age INT,
       salary DOUBLE,
       is_active BOOLEAN,
       created_at TIMESTAMP(3),
       updated_at TIMESTAMP(3),
       PRIMARY KEY (id) NOT ENFORCED
   ) WITH (
       'connector' = 'ytsaurus',
       'proxy' = 'localhost:8081',
       'path' = '//tmp/flink_simple_test_table',
       'credentials-source' = 'options',
       'username' = 'admin',
       'token' = 'password',
       'schema' = '[
           {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
           {"name"="name";"type"="string";"required"=%false};
           {"name"="age";"type"="int64";"required"=%false};
           {"name"="salary";"type"="double";"required"=%false};
           {"name"="is_active";"type"="boolean";"required"=%false};
           {"name"="created_at";"type"="string";"required"=%false};
           {"name"="updated_at";"type"="string";"required"=%false}
       ]'
   );
   ```

3. Запустите джобу, которая будет записывать сгенерированные данные в динамическую таблицу {{product-name}}:

   ```sql
   INSERT INTO ytsaurus_simple_sink
   SELECT
       id,
       name,
       age,
       salary,
       is_active,
       created_at,
       CURRENT_TIMESTAMP AS updated_at
   FROM simple_datagen_source;
   ```

4. Следите за работой джобы по адресу [localhost:8083](http://localhost:8083)

   ![](../../../../../_images/flyt-connector-simple-sink-job-ui.png)

5. Таблица `flink_simple_test_table` будет создана в директории `/tmp/flink_simple_test_table` и будет содержать результаты выполнения Flink джобы.

   ![](../../../../../_images/flyt-connector-simple-sink-result-ui.png)

Поздравляем! Вы запустили свою первую джобу с {{product-name}} и Apache Flink.

## Что дальше {#whats-next}

- [Примеры](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md) — партиционирование, Lookup-операции, запись в очередь и чтение из неё;
- [Справочник](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md) — параметры коннекторов `ytsaurus` и `ytsaurus-queue`, формат схемы и способы аутентификации;
- [Обзор коннектора](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md) — возможности коннектора и принципы его работы.
