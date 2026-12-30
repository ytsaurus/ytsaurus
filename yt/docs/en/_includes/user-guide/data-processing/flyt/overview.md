# Overview

FLYT is a project for integrating [Apache Flink](https://flink.apache.org/) with {{product-name}}. It lets you use Flink for streaming and batch data processing, reading data from {{product-name}} and writing results back in real time.

## Components {#components}

- [flink-connector-ytsaurus](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md) — Apache Flink connector for sorted dynamic tables and queues in {{product-name}}. It supports writes, reading bounded streams, and Lookup operations for tables, as well as continuous reading from and writing to queues;
- [flink-yson](../../../../user-guide/data-processing/flyt/flink-yson.md) — formatter for working with [YSON](../../../../user-guide/storage/yson.md) in Flink jobs.

## Getting Started {#getting-started}

If you are new to FLYT, start with the [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) section in the connector documentation.
