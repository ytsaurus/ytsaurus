## Java SDK


Is released as packages in [Maven Central](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client).




**Releases:**

{% cut "**1.2.18**" %}

**Release date:** 2026-12-03


**Release page:** [1.2.18](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.18)


**Maven Central:** [1.2.18](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.18)


#### Features:
- Expose tablet barrier timestamps in `getTabletInfos`: `TabletInfo.getBarrierTimestamp()` [fbc31ea5a24d97eb9030ca68408ea7885851cbde]
- Support Query Tracker progress options in `GetQuery`: `GetQuery.Builder.setProgressOptions` [d7e3b8eb27f7227d43afc1634412f60eb70a21c3]
- Expose HyperLogLog column digests: `ColumnarStatistics.getColumnHyperLogLogDigests()` and `HyperLogLogDigest` [0183c80660c5e3b89909e37dcf7d251417856287]
- Add `getColumnarStatistics` with per-column data weights and min/max values [a9596c94995d5f36ff591eba42b69b74b1fb76e3]
- Add `setCumulativeDataWeights` option to `ReshardTable` [7cbe51b5495d705c6ae6473d9a9d295d5c6b74c3]
- Add RPC proxy address and original request id to `RpcRequestDescriptor` [418efa1ff0cdcf27a87a4c2f4e8c95fd05f6a61a]
- Read tables in Arrow through the generic `Format.arrow()` rowset format instead of `RF_ARROW` [e5335aed35140a27731b25266786156bcb77db41]
- The SDK is now built with JDK 21; published artifacts stay Java 11 compatible [76dd5ff6ba661c731ab8f9517da01727a5e870ab]
- Support reaching YTsaurus through an HTTP CONNECT forward proxy: `ClientBuilder.setHttpConnectProxy(host, port)` routes both HTTP proxy discovery and RPC traffic through the proxy [c3198b2e6d29bf860a3942da1b0ff414f5b599b4]

#### Fixes:
- Fixed `YTsaurusClient` close leaking the HTTP proxy discovery thread: on Java 21+ the thread stops on close, on Java 11–20 it stops after the client is garbage collected [0a66f47a98179fc9de82c4a68482bab25b1336d3]
- The table writer with `needRetries` now retries failed batches with its own policy (up to 10 attempts) instead of the `RetryPolicy` from `RpcOptions` [8923d9e62ba50dea80cd9a012baa1794e5c18813]
- Fixed equality comparisons for composite values in `UnversionedValue` [64d040b59d0b6953e888ecfba971f88df2e306cc]
- Use the canonical extensionless `app_latest` Porto base layer path for Focal by default in operations [16f2e76ec5a655443366d93edc6a21f78cf4d602]
- Accept `&#<id>` paths in `RichYPath` [f17ad9b1412893e8230a7b3cafb9f2bf00bf024b]
- Fixed shuffle compression: the codec is now set once with `StartShuffle.Builder.setCodec`; push-based shuffle corrupted reads when reader and writer codecs differed, pull-based shuffle ignored compression [d02ecae3e533bc7a58f3de445f17730aca80a866]
- Raised the maximum decimal precision from 35 to 76; `Decimal.binaryToText` now throws when the binary length does not match the precision [9f61f1be62c831a52939509afae8dba0ff36177c]
- Incompatible: shuffle reader and writer configs are now set once with `StartShuffle.Builder.setConfig`, which takes the whole shuffle config and replaces `setPushConfig` (the former push config goes under the `push` key); `setConfig` is removed from `CreateShuffleReader` and `CreateShuffleWriter`. Shuffle reads now run under the `user_batch` workload category instead of `idle` [6aee6745e5c601d4b3b7df18dd4708fa9a0940d7]
- Fixed races in table, partition and shuffle stream readers [1c33b92a5eed5066826711b4ded9e4fc9b6997d4]


{% endcut %}


{% cut "**1.2.17**" %}

**Release date:** 2026-07-30


**Release page:** [1.2.17](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.17)


**Maven Central:** [1.2.17](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.17)


#### Features:
- Retry `DirectYTsaurusClient` requests according to the `RetryPolicy` configured in `RpcOptions` [ee088b1a3638d4a5fbac3f639dc7c09c6d068d06]
- Support `diskRequest` in `CommandSpec`, `MapperSpec` and `ReducerSpec` [00ea7fe0dc346a7180c949b801dad6d83f6714f3]
- Support `UnregisterQueueConsumer` [ce1ba0db13680be6bd9992af8c7a096d44488c42]
- Support push-based shuffle API: `setUsePushBasedShuffle` and `setSchema` in `StartShuffle` [ad2c6fde1ee188486068fe4a69a379189128c688]
- Add `pushConfig` option to `StartShuffle` [4f334f912cfc1c685c552835da64640db126ff3e]
- Support prerequisite transactions on `CommitTransaction` [b066ec2b7323a4e5deb7b4aaf64e96119f9814da]
- Add `QUEUE_CONSUMER` and `QUEUE_PRODUCER` to `CypressNodeType` [a024c95be7715d9ddaa18cac5928180d49dc41fa]

#### Fixes:
- Fixed per-request timeout being ignored in `FailoverRpcExecutor`; `RpcOptions.globalTimeout` is now a default that a request can override [b099c481764411645ed1aa75945c70a5e259fa85]
- Fixed `TableSchema.toBuilder()` mutating the original schema [700962be850e6822345eb7fae54a6c0cf97255d0]
- Speed up `String` serialization in `YsonBinaryWriter` by avoiding a per-string byte array copy [e19476ee14816744efc6949761490ca9ac0dc14b]
- Fixed possible native memory leak in `ZlibCodec` [f836bf83ae4eb80d34475c11edd4bdfaa46d3112]

{% endcut %}


{% cut "**1.2.16**" %}

**Release date:** 2026-05-25


**Release page:** [1.2.16](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.16)


**Maven Central:** [1.2.16](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.16)


#### Features:
- Move `YTreeSerializers` to `ytsaurus-client-core` module [55bf34b0a413399870c1c576fb634a04ed87b38b]
- Add attributes filter to `GetJob` [05667697aa625b51df7055d9f737354d98b5055a]
- Match `Tuple` and `Variant` to `COMPOSITE` type for typeV3 [9fd9d56162bb039ede5e1722ed2980a8bbcb92f9]

{% endcut %}


{% cut "**1.2.15**" %}

**Release date:** 2026-04-29


**Release page:** [1.2.15](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.15)


**Maven Central:** [1.2.15](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.15)


#### Features:
- Support `AttachTransaction` [30d8fa3bd2fd17ca2277517f2928dec06da15199]
- Implement `SuppressableAccessTrackingOptions` [45cea080eace9c29a05fe693166abc9250d8f5b1]
- Support compressed data size parameter in `PartitionTables` method [212229494209279cdea52254cc1af67369ff08f2]

#### Fixes:
- Fixed NPE in stream writer when `onPayload` arrives before `onStartStream` [7e625a51db05eb717f010ce00b33e135de029268]

{% endcut %}


{% cut "**1.2.14**" %}

**Release date:** 2026-03-25


**Release page:** [1.2.14](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.14)


**Maven Central:** [1.2.14](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.14)


#### Features:
- Support optional `expressionBuilderVersion` in `SelectRowsRequest` [1736128d2d5b83f9881112d71e5b203bdd3c65d0]
- Add `GetCurrentUser` method [b5f3560971dc1eafe530180df21d7f8eefd91d8b]
- Support non-optional list elements in Entity from table schema [4635b29bb95c2bfe2f2b4f66fb6f6e45d8c7adb4]
- Support listener for tracking bytes received by the client [e7c49e711236d3dcf81c27c9877f72deb17fce40]

#### Fixes:
- Fixed repeated fields accumulation in `TableAttachmentProtobufReader` [3d58a41edb1bdfe62533f9ad8c253f2f992cb5ba]
- Fixed `CheckPermission` column parameters to allow nulls, since it was failing at API side with "Cannot specify columns for full_read permission check" [b87a0ade9bf289f89f91b02bb996e00fd3b90b13]
- Added `MessageLite` support for `TiType` column definition and `EntitySkiffSerializer` [2675dd884e8779457856c68870c72646533c8c18]

{% endcut %}


{% cut "**1.2.13**" %}

**Release date:** 2026-02-16


**Release page:** [1.2.13](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.13)


**Maven Central:** [1.2.13](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.13)


#### Features:
- Support `Short` in `YTreeBuilder`.
- Add `findByCode` to `YTsaurusErrorCode`.

#### Fixes:
- Fix empty attachment size (1 instead of 0).
- Optimize `ColumnValueType` internal representation for performance (replace `Map` with `Array`).
- Pre-compute column type and wire type in `ColumnSchema`.

{% endcut %}


{% cut "**1.2.12**" %}

**Release date:** 2025-12-11


**Release page:** [1.2.12](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.12)


**Maven Central:** [1.2.12](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.12)


#### Features
* Add methods lookupRowsV2, versionedLookupRowsV2 and multiLookupRowsV2 with partial result support.
* Support 'omit\_inaccessible\_rows' flag in read\_table and read\_table\_partition API calls.

#### Fixes
* Make query statistics aggregates public.
* Update log4j and log4j-slf4j versions in order to fix vulnerability in log4j.

{% endcut %}


{% cut "**1.2.11**" %}

**Release date:** 2025-10-23


**Release page:** [1.2.11](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.11)


**Maven Central:** [1.2.11](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.11)


#### Features
* Add `execute` method to `MultiYTsaurusClient`.
* Support `YPath` empty root designator for operation spec.
* Support `PatchOperationSpec` method.
* Add API for distributed reading: `createTablePartitionReader`.
* Add `PullQueue` method.
* Implement a pretty-print mode for YSON text serialization.
* Add API for distributed writing: `startDistributedWriteSession`, `writeTableFragment`, `finishDistributedWriteSession`.
* Support listener (`RpcClientListener`) for tracking bytes sent by the client.
* Add `sortOrder` flag to `ListQueries`.

#### Fixes
* Fix `OperationContext.getTableIndex()` when using `ReducerWithKey`.

{% endcut %}


{% cut "**1.2.10**" %}

**Release date:** 2025-07-17


**Release page:** [1.2.10](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.10)


**Maven Central:** [1.2.10](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.10)


* Add `range` to `CreateShuffleReader`.
* Add `writerIndex`, `overwriteExistingWriterData` to `CreateShuffleWriter`.
* Minor fixes and improvements to error messages.

{% endcut %}


{% cut "**1.2.9**" %}

**Release date:** 2025-04-08


**Release page:** [1.2.9](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.9)


**Maven Central:** [1.2.9](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.9)


* Add `fullResult` to `QueryResult`.
* Add `QueryStatistics` to `SelectRowsResult`.
* Set type 'composite' instead of 'any' for complex types in `UnversionedValue`.
* Support 'sort_by' in ReduceSpec.
* Add API methods for working with Shuffle Service.
* Support retries for cross cell copy/move.
* Support additional secrets in `StartQuery`.
* Add retry for timeout `YTsaurusError`.
* Don't fail on 'cluster' attribute in queue and consumer paths in the listQueueConsumerRegistrations.

{% endcut %}


{% cut "**1.2.8**" %}

**Release date:** 2025-01-23


**Release page:** [1.2.8](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.8)


**Maven Central:** [1.2.8](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.8)


* Update protobuf to 3.25.5 version.
* Support for the ability to use a custom `TableRowsSerializer` provided through the `SerializationContext`.
* Change protobuf type of `YPath` and `RichYPath` parameters: `string` -> `bytes`.
* Remove "command" from "started_by" spec field.

{% endcut %}


{% cut "**1.2.7**" %}

**Release date:** 2024-11-25


**Release page:** [1.2.7](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.7)


**Maven Central:** [1.2.7](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.7)


* Add the `RequestMiddleware` interface to subscribe on request start.
* Support `ListQueueConsumerRegistrations`.
* Add monitoring callback interface for `MultiYTsaurusClient`.
* Refactor `MultiYTsaurusClient`.
* Support `YT_BASE_LAYER`.
* Fix resource leak in the `ClientPool`.

{% endcut %}


{% cut "**1.2.6**" %}

**Release date:** 2024-09-05


**Release page:** [1.2.6](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.6)


**Maven Central:** [1.2.6](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.6)


* `YsonJsonConverter` has been released.
* Support for `Date32`, `Datetime64`, `Timestamp64`, `Interval64` types.
* Fixed a bug that caused `writeTable` to fail if the table schema did not match the user-specified schema.

{% endcut %}


{% cut "**1.2.5**" %}

**Release date:** 2024-08-20


**Release page:** [1.2.5](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.5)


**Maven Central:** [1.2.5](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.5)


* Added MultiYTsaurusClient.
* Support for MultiLookupRows request.
* Fixed a bug that caused an infinite wait for proxy discovery when the connection failed.
* Fixed a bug that caused the operation output table to be created without a user-specified transaction.

{% endcut %}


{% cut "**1.2.4**" %}

**Release date:** 2024-06-18


**Release page:** [1.2.4](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.4)


**Maven Central:** [1.2.4](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.4)


* Support for JPA `@Embedded`/`@Embeddable` annotations.
* Support for URL schema to detect the usage of TLS.
* Implemented YT Query Tracker API methods.


{% endcut %}


{% cut "**1.2.3**" %}

**Release date:** 2024-05-27


**Release page:** [1.2.3](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.3)


**Maven Central:** [1.2.3](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.3)


* Introduced `DiscoveryClient`.
* The following types are supported in `@Entity` fields (use `@Column(columnDefinition=“...”)` to specify type):
    * enum -> utf8/string; 
    * String -> string;
    * Instant -> int64;
    * YsonSerializable -> yson.
* Fixed a bug due to which `YTsaurusClient` did not terminate.

{% endcut %}


{% cut "**1.2.2**" %}

**Release date:** 2024-04-11


**Release page:** [1.2.2](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.2)


**Maven Central:** [1.2.2](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.2)


* Supported placeholder values in SelectRowsRequest.
* Supported specifying the proxy network name.
* Supported set(Input/Output)Format in CommandSpec.
* Fixed a bug that caused NoSuchElementException in SyncTableReader.
* Fixed a bug that caused the table to be recreated when writing without "append".

{% endcut %}


{% cut "**1.2.1**" %}

**Release date:** 2024-01-29


**Release page:** [1.2.1](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.1)


**Maven Central:** [1.2.1](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.1)


* Supported serializable mapper/reducer.
* Added completeOperation method.
* Implemented three YT Queues API methods: registerQueueConsumer, advanceConsumer, pullConsumer.
* Added AggregateStatistics to MultiTablePartition.
* Some minor bug fixes.

{% endcut %}


{% cut "**1.2.0**" %}

**Release date:** 2023-09-18


**Release page:** [1.2.0](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.0)


**Maven Central:** [1.2.0](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.2.0)


- Fixed a bug that caused `SyncTableReaderImpl` internal threads would not terminate.
- In the `WriteTable` request, the `needRetries` option is set to `true` by default.
- The `WriteTable` request has `builder(Class)` now; using it, you can omit the `SerializationContext` if the class is marked with the `@Entity` annotation, implements the `com.google.protobuf.Message` or `tech.ytsaurus.ysontree.YTreeMapNode` interface (serialization formats will be `skiff`, `protobuf` or `wire` respectively).
- The `setPath(String)` setters in the `WriteTable` and `ReadTable` builders are `@Deprecated`.
- The interfaces of the `GetNode` and `ListNode` request builders have been changed: `List<String>` is passed to the `setAttributes` method instead of `ColumnFilter`, the `null` argument represents `universal filter` (all attributes should be returned).
- Added the `useTLS` flag to `YTsaurusClientConfig`, if set to `true` `https` will be used for `discover_proxies`.

{% endcut %}


{% cut "**1.1.1**" %}

**Release date:** 2023-07-26


**Release page:** [1.1.1](https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.1.1)


**Maven Central:** [1.1.1](https://central.sonatype.com/artifact/tech.ytsaurus/ytsaurus-client/1.1.1)


- Fixed validation of `@Entity` schemas: reading a subset of table columns, a superset of columns (if the types of the extra columns are `nullable`), writing a subset of columns (if the types of the missing columns are `nullable`).
- The following types are supported in `@Entity` fields:
     - `utf8` -> `String`;
     - `string` -> `byte[]`;
     - `uuid` -> `tech.ytsaurus.core.GUID`;
     - `timestamp` -> `java.time.Instant`.
- If an operation started by `SyncYTsaurusClient` fails, an exception will be thrown.
- Added the `ignoreBalancers` flag to `YTsaurusClientConfig`, which allows to ignore balancer addresses and find only rpc proxy addresses.

{% endcut %}

