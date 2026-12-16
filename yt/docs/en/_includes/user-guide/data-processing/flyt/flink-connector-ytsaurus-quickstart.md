# Quick Start with Apache Flink Connector {{product-name}}

In this guide, you set up an environment for working with {{product-name}} and Apache Flink, and then run your first job that writes data to a {{product-name}} dynamic table.

## 1. Install a {{product-name}} cluster {#quick-start-install-ytsaurus}

You can skip this step if you already have a cluster configured.

For local development and testing, follow the official documentation to {% if audience == "public" %}[install the {{product-name}} cluster via Kind](../../../../overview/try-yt.md){% else %}[install the {{product-name}} cluster via Kind](../../../../quickstart.md){% endif %}. For production deployments, follow the [{{product-name}} Admin Guide](../../../../admin-guide/install-ytsaurus.md).

{% note info %}

`flink-connector-ytsaurus` uses the [Java {{product-name}} client](../../../../api/java/examples.md). Before you start, verify which proxy address you need to specify in the `proxy` parameter for your environment.

{% endnote %}

## 2. Install an Apache Flink cluster {#quick-start-install-flink}

Install an Apache Flink `{{flink-version}}` or `{{flink-2-version}}` cluster using the official documentation: [Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink) or [Flink 2.3](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/getting-started/local_installation/). For Apache Flink `{{flink-version}}`, use connector version 1.x. For Apache Flink `{{flink-2-version}}`, use connector version 2.x.

## 3. Install Flink Connector {{product-name}} in the Apache Flink cluster {#quick-start-install-connector}

Build the connector from source (see [Building from Source](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus#build-steps)) or download it from the [Maven repository](https://central.sonatype.com/artifact/tech.ytsaurus.flyt.connectors.ytsaurus/flink-connector-ytsaurus). After you build or download the connector, place the resulting JAR file in `${FLINK_ROOT}/lib`.

## 4. Change the Flink Web UI port {#quick-start-change-flink-port}

Open the `conf/config.yaml` file and change the `rest.port` parameter from `8081` to `8083` to avoid port conflicts with {{product-name}}.

## 5. Start the Apache Flink cluster with Flink SQL Client {#quick-start-start-flink}

Start the Apache Flink cluster:
```bash
./bin/start-cluster.sh
```

Start Flink SQL Client:
```bash
./bin/sql-client.sh
```

## 6. Run the demo job {#quick-start-run-demo-job}

1. Create a Datagen source:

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

2. Create a {{product-name}} sink:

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

3. Run a job that writes the generated data to a {{product-name}} dynamic table:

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

4. Monitor job progress at [localhost:8083](http://localhost:8083).

   ![](../../../../../_images/flyt-connector-simple-sink-job-ui.png)

5. The table `flink_simple_test_table` will be created in the `/tmp/flink_simple_test_table` directory and will contain the results of the Flink job.

   ![](../../../../../_images/flyt-connector-simple-sink-result-ui.png)

Congratulations! You've launched your first job with {{product-name}} and Apache Flink.

## What's Next {#whats-next}

- [Examples](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md) — partitioning, Lookup operations, and writing to and reading from queues;
- [Reference](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md) — `ytsaurus` and `ytsaurus-queue` connector options, the schema format, and authentication methods;
- [Connector overview](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md) — connector features and how the connector works.
