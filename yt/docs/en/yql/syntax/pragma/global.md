# Global

## Scope {#pragmascope}

Unless otherwise specified, a global pragma affects all the subsequent expressions up to the end of the module where it's used. If necessary and logically possible, you can change the value of this setting several times within a given query to make it different at different execution steps.

There are also special scoped pragmas with the scope defined by the same rules as the scope of [named expressions](../expressions.md#named-nodes). Their scope is limited to certain SQL blocks, including ACTION, SUBQUERY, and lambda.

Unlike scoped pragmas, global pragmas can only be used in the global scope (not inside [DEFINE ACTION](../action.md#define-action) and [DEFINE SUBQUERY](../subquery.md#define-subquery)).

## AutoCommit {#autocommit}

| Value type | By default |
| --- | --- |
| Flag | false |

Automatically perform [COMMIT](../commit.md) after each expression.

## TablePathPrefix {#table-path-prefix}

| Value type | By default |
| --- | --- |
| String | — |

Add the specified prefix to the cluster table paths. Works on the same principle as merging paths in a file system: supports references to the parent catalog `..` and doesn't require adding a slash to the right. For example,

```yql
PRAGMA TablePathPrefix = "home/yql";
SELECT * FROM test;
```

The prefix is not added if the table name is an absolute path (starts with /).

## UDF {#udf}

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| String | — | Static |
| String, the name of the prefix appended to all modules | "" | Static |

Importing all UDFs from the specified library. For the pragma to work, the library must be attached to the query using the ![ico](../../../../_images/qt-ui-attach.png){width=30 height=30} icon. Please note that the library must be shared library (.so) and compiled for Linux x64.

When setting a prefix, it's appended before the names of all loaded modules, e.g. CustomPrefixIp::IsIPv4 instead of Ip::IsIPv4. Setting the prefix lets you use  different versions of the same UDF.

## RuntimeLogLevel {#runtime-log-level}

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| String, one of the following: `Trace`, `Debug`, `Info`, `Notice`, `Warn`, `Error`, or `Fatal` | `Info` | Static |

Lets you change the computation logging level (for example, for UDFs) at query runtime or at the UDF signature declaration stage.

## UseTablePrefixForEach {#use-table-prefix-for-each}

| Value type | By default |
| --- | --- |
| Flag | false |

`EACH`/`PARTITION_LIST` use [TablePathPrefix](#table-path-prefix) for each list item.

## Warning {#warning}

| Value type | By default |
| --- | --- |
| 1. Action<br/>2. Warning code or "*" | — |

Action:

* `disable`: Disable.
* `error`: Treat as an error.
* `default`: Revert to the default behavior.

The warning code is returned with the text itself (it's displayed on the right side of the web interface).

Examples:

`PRAGMA Warning("error", "*");`
`PRAGMA Warning("disable", "1101");`
`PRAGMA Warning("default", "4503");`

In this case, all the warnings are treated as errors, except for warnings `1101` (will be disabled) and `4503` (will be processed by default, that is, remain a warning). Since warnings may be added in new YQL releases, use `PRAGMA Warning("error", "*");` with caution (at least cover such queries with autotests).

[List of warning and error codes]({{yql.pages.syntax.pragma.error-code-list}})

## Greetings {#greetings}

| Value type | By default |
| --- | --- |
| Text | `"Hello, world! And best wishes from the YQL Team!"` |

Sets the text of an `Info` diagnostic message that YQL generates when parsing the query.

For example, you can specify your own message with `PRAGMA Greetings("It's a good day!");`. If you use `PRAGMA Greetings;` without an argument, YQL uses the default text.

If the query succeeds, Query Tracker doesn't display this message. If the query fails, YQL may send the message to Query Tracker along with the error details.

To display text in the result table, run `SELECT 'Hello, world!' AS greeting;`.

## WarningMsg {#warningmsg}

| Value type | By default |
| --- | --- |
| Text | — |

Issue the specified text as the query's Warning message.

Example: `PRAGMA WarningMsg("Attention!");`

## DqEngine {#dqengine}

Controls distributed query execution (DQ). The default mode depends on the YQL Agent configuration.

{% note info %}

To run queries using DQ, the cluster must have the DQ engine installed and configured.

{% endnote %}

* `"disable"` disables DQ.
* `"auto"` uses DQ whenever possible to avoid starting MapReduce operations. The query can use {{product-name}} operations for other computations.
* `"force"` requires DQ. If the query can't run in DQ, it fails.

Starting with language version [2026.03](../../changelog/2026.03.md#robot-dq), QT Worker disables automatic DQ selection by default for accounts tagged `is_robot`. If Query Tracker uses QT Worker, specify `PRAGMA DqEngine = "auto";` to allow DQ for the query.

## SimpleColumns {#simplecolumns}

`SimpleColumns` / `DisableSimpleColumns`

| Value type | By default |
| --- | --- |
| Flag | true |

If using `SELECT foo.* FROM ... AS foo`, delete the `foo.`  prefix from the names of the resulting columns.

It also works for [JOIN](../join.md), but then it may crash if there's a name conflict (which can be resolved through [WITHOUT](../select/without.md) and renaming columns). For JOIN in SimpleColumns mode, an implicit Coalesce is made for key columns: the query `SELECT * FROM T1 AS a JOIN T2 AS b USING(key)` in the SimpleColumns mode works same as `SELECT a.key ?? b.key AS key, ... FROM T1 AS a JOIN T2 AS b USING(key)`

## CoalesceJoinKeysOnQualifiedAll

`CoalesceJoinKeysOnQualifiedAll` / `DisableCoalesceJoinKeysOnQualifiedAll`

| Value type | By default |
| --- | --- |
| Flag | true |

Controls implicit Coalesce for the key `JOIN` columns in the SimpleColumns mode. If the flag is set, key columns are coalesced if there is at least one expression in the format `foo.*` or `*` in SELECT: for example, `SELECT a.* FROM T1 AS a JOIN T2 AS b USING(key)`. If the flag isn't set, JOIN keys are coalesced only if there is an asterisk '*' after `SELECT`.

## StrictJoinKeyTypes

`StrictJoinKeyTypes` / `DisableStrictJoinKeyTypes`

| Value type | By default |
| --- | --- |
| Flag | false |

If the flag is set, [JOIN](../join.md) will require a strict match of key types.
By default, `JOIN` preconverts keys to a shared type, which might result in performance degradation.

`StrictJoinKeyTypes` is a [scoped](#pragmascope) setting.


## AnsiInForEmptyOrNullableItemsCollections

| Value type | By default |
| --- | --- |
| Flag | false |

This pragma brings the behavior of the `IN` operator in accordance with the standard when there's `NULL` in the left or right side of `IN`. The behavior of `IN` when on the right side there is a Tuple with elements of different types also changed. Examples:

`1 IN (2, 3, NULL) = NULL (was Just(False))`
`NULL IN () = Just(False) (was NULL)`
`(1, null) IN ((2, 2), (3, 3)) = Just(False) (was NULL)`

For more information about the `IN` behavior when operands include NULLs, see [here](../expressions.md#in). You can explicitly select the old behavior by specifying the pragma `DisableAnsiInForEmptyOrNullableItemsCollections`. If no pragma is set, you'll see a warning, and the original variant will be used.

## AnsiRankForNullableKeys

| Value type | By default |
| --- | --- |
| Flag | false |

Aligns the ``RANK`/`DENSE_RANK` behavior with the standard if there are optional types in the window sort keys or in the argument of such window functions. It means that:

* The result type is always Uint64 rather than Uint64?;
* NULLs in keys are treated as equal to each other (the current implementation returns NULL).

You can explicitly select the old behavior by specifying the pragma `DisableAnsiRankForNullableKeys`. If no pragma is set, you'll see a warning, and the original variant will be used.

## AnsiCurrentRow

| Value type | By default |
| --- | --- |
| Flag | false |

`AnsiCurrentRow` and `DisableAnsiCurrentRow` control the implicit window frame when the window has an [`ORDER BY`](../select/order_by.md) clause. Neither pragma takes arguments.

If `AnsiCurrentRow` is not set, the `(ORDER BY key)` window is equivalent to `(ORDER BY key ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`. With `AnsiCurrentRow`, the window behaves like `(ORDER BY key RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.

The difference is in `CURRENT ROW` interpretation. In `ROWS` mode, `CURRENT ROW` is interpreted literally: the current row in the partition.
And in `RANGE` mode, the end of the `CURRENT ROW` frame means "the last row in the partition with the sorting key equal to the current row".

## OrderedColumns {#orderedcolumns}

`OrderedColumns` / `DisableOrderedColumns`

Preserve the [order of columns](../select/index.md#orderedcolumns) to `SELECT` / `JOIN` / `UNION [ALL]` / `INTERSECT [ALL]` / `EXCEPT [ALL]` and save it when writing the results. The order of columns is undefined by default.

## PositionalUnionAll {#positionalunionall}

Enable the standard columnar execution for [UNION [ALL]](../select/operators.md#union), [INTERSECT [ALL]](../select/operators.md#intersect), and [EXCEPT [ALL]](../select/operators.md#except). This automatically enables [ordered columns](#orderedcolumns).

## RegexUseRe2

| Value type | By default |
| --- | --- |
| Flag | false |

Use Re2 UDF instead of Pcre for executing `REGEX`,`MATCH`,`RLIKE`, and SQL operators. Re2 UDF supports correct processing of Unicode symbols, unlike Pcre UDF, which is used by default.

## ClassicDivision

| Value type | By default |
| --- | --- |
| Flag | true |

In the classical version, the result of integer division remains integer (by default). If disabled, the result is always Double.

`ClassicDivision` is a [scoped](#pragmascope) setting.

## TestBitStringSemantics {#testbitstringsemantics}

This pragma controls how [TestBit](../../builtins/basic.md#testbit-strings) handles `String`, `Utf8`, and their optional types. It has no effect on integer arguments.

#|
|| **Argument** | **Default** ||
|| `'legacy'`, `'new'`, or `'fail'` | `'legacy'` before version 2026.03, `'new'` starting with 2026.03 ||
|#

- `'legacy'` returns `Bool?` for all strings. A missing string yields `Just(false)`.
- `'new'` returns `Bool` for non-optional strings and `Bool?` for optional strings. A missing string yields `NULL`.
- `'fail'` triggers a type error for calls to `TestBit` with string arguments, including optional strings.

All three modes are available in language versions 2026.02 and 2026.03. This is a [scoped pragma](#pragmascope).

For example, you can test how version 2026.03 handles a missing string while still using version 2026.02.

```yql
PRAGMA TestBitStringSemantics = 'new';
SELECT TestBit(Nothing(String?), 0); -- NULL
```

## CheckedOps

| Value type | By default |
| --- | --- |
| Flag | false |

When enabled: if aggregate functions SUM/SUM_IF, binary operations `+`, `-`, `*`, `/`, `%`, or unary operation `-` on integers result in an overflow beyond the range of the target argument or result type, return `NULL`. When disabled: overflow isn't checked.

Has no effect on floating point or `Decimal` numbers.

`CheckedOps` is a [scoped](#pragmascope) setting.

## UnicodeLiterals {#unicodeliterals} {#UnicodeLiterals}

`UnicodeLiterals`/`DisableUnicodeLiterals`

| Value type | By default |
| --- | --- |
| Flag | false |

When the mode is enabled, string literals without suffixes like "foo"/'bar'/@@multiline@@ will have the `Utf8` type. If disabled, then `String`.

`UnicodeLiterals` is a [scoped](#pragmascope) setting.

## WarnUntypedStringLiterals

`WarnUntypedStringLiterals`/`DisableWarnUntypedStringLiterals`

| Value type | By default |
| --- | --- |
| Flag | false |

When the mode is enabled, string literals without a suffix like "foo"/'bar'/@@multiline@@ will prompt a warning. It can be suppressed if you explicitly select the `s` suffix for the `String` type or the `u` suffix for the `Utf8` type.

`WarnUntypedStringLiterals` is a [scoped](#pragmascope) setting.

## SimplePg

`SimplePg`/`DisableSimplePg`

| Value type | By default |
| --- | --- |
| Flag | false |

When the mode is enabled, all functions from the [SimplePg module](../../udf/list/simple_pg.md) are imported into the global function space.
When the mode is disabled, these functions require the `SimplePg::` prefix to be called.

`SimplePg` is a [scoped](#pragmascope) setting.

## AllowDotInAlias

| Value type | By default |
| --- | --- |
| Flag | false |

Enable dot in names of result columns. This behavior is disabled by default, since the further use of such columns in `JOIN` is not fully implemented.

## WarnUnnamedColumns

| Value type | By default |
| --- | --- |
| Flag | false |

Generate a warning if a column name (in the format `column[0-9]+`) was automatically generated for an unnamed expression in `SELECT`.

## GroupByLimit

| Value type | By default |
| --- | --- |
| Positive number | 32 |

Increasing the limit on the number of groups in [GROUP BY](../group_by.md).

## GroupByCubeLimit

| Value type | By default |
| --- | --- |
| Positive number | 5 |

Increasing the limit on the number of dimensions in [GROUP BY](../group_by.md#rollup-cube-group-sets).

Use this option with care: the computational complexity of the query grows exponentially with the number of dimensions.

## CostBasedOptimizer {#costbasedoptimizer}

| Value type | Default |
| --- | --- |
| String: `disable` / `pg` / `native` | disable |

Enables the cost-based optimizer for `JOIN` order. It reorders inputs to minimize plan cost based on table statistics and applies only when there are more than two inputs.

* `disable`: Optimization is disabled.
* `native`: Native optimizer, recommended for YT.
* `pg`: Optimizer based on PostgreSQL algorithms.

This is a static pragma: its value is fixed before the query optimization stage.

## ResultRowsLimit {#result-rows-limit}

Limits the number of rows in each query result. For example, `PRAGMA ResultRowsLimit = "10";` returns at most ten rows per `SELECT` statement that produces a result.

Specify a nonnegative integer. The default is `0`, which imposes no additional limit. Query Tracker limits still apply.

## ResultSizeLimit {#result-size-limit}

Limits the result size in bytes. Specify a nonnegative integer, for example, `PRAGMA ResultSizeLimit = "1024";`. The default is `0`, which imposes no additional limit.

## BlockEngine {#block-engine}

Controls block processing. For example, use `PRAGMA BlockEngine = "auto";` to allow block processing where supported.

* `"disable"` disables block processing. This is the default unless the service configuration overrides it.
* `"auto"` allows block processing for operations that support it.
* `"force"` requires block processing.

## JsonQueryReturnsJsonDocument {#json-query-returns-json-document}

With `PRAGMA JsonQueryReturnsJsonDocument;`, [`JSON_QUERY`](../../builtins/json.md#json_query) returns `JsonDocument?`. The `DisableJsonQueryReturnsJsonDocument` pragma restores the previous return type, `Json?`. This return type is deprecated and triggers a warning.

YQL disables this pragma by default. Cluster settings can override this default.

## AnsiOptionalAs {#ansi-optional-as}

Makes `AS` optional before aliases in `SELECT` and `GROUP BY`. For example, you can write `SELECT 1 AS value;` as `SELECT 1 value;`. To require `AS`, specify `PRAGMA DisableAnsiOptionalAs;`.

YQL enables this pragma by default. Cluster settings can override this default.

## WarnOnAnsiAliasShadowing {#warn-on-ansi-alias-shadowing}

Enables a warning when an alias without `AS` matches an input column name. For example, if the table has columns `a` and `b`, `SELECT a b FROM t;` might indicate a missing comma.

If you meant to rename `a` to `b`, write `SELECT a AS b FROM t;`. To disable the warning, specify `PRAGMA DisableWarnOnAnsiAliasShadowing;`.

YQL enables this pragma by default. Cluster settings can override this default.

## AnsiImplicitCrossJoin {#ansi-implicit-cross-join}

Allows comma-separated sources in `FROM`. In this mode, `FROM a, b` produces the same Cartesian product as `FROM a CROSS JOIN b`. To disallow implicit joins, specify `PRAGMA DisableAnsiImplicitCrossJoin;`.

YQL disables this pragma by default. Cluster settings can override this default.
