# Data types

ClickHouse has a wide variety of [data types](https://clickhouse.com/docs/{{lang}}/sql-reference/data-types) available. {{product-name}} uses its own data type system. Although the ClickHouse data type system largely overlaps that of {{product-name}}, some data types from {{product-name}} may not exist in ClickHouse, and vice versa. For a complete list of the types supported in the {{product-name}} system, see [{{product-name}} data types](../../../../../user-guide/storage/data-types.md).

## Primitive data types

The table below shows the correspondence between the __primitive__ (not composite) ClickHouse and {{product-name}} types.

| {{product-name}} type | ClickHouse type | Comment |
| -------------- | --------------- | ------------------------------------------------------------ |
| `intN, uintN` | `intN, uintN` | Integer numeric columns from the ClickHouse point look like (U)Int of the appropriate digit capacity. |
| `boolean` | `YtBoolean` | There are no Booleans in regular ClickHouse, they are represented as single-byte unsigned numbers (`UInt8`) with values 0 and 1. CHYT supports the additional `YtBoolean` type that is similar to the `UInt8` type in ClickHouse computations, but is interpreted as a `boolean` when written to a {{product-name}} table. |
| `string, utf8` | `String` | Strings are available as string |
| `double` | `Float64` |                                                              |
| `date` | `Date` |
| `datetime` | `DateTime` |
| `any` | `String` | Any columns are read by the ClickHouse engine as string columns containing data in YSON. See also: [`chyt.composite.default_yson_format`](../../../../../user-guide/data-processing/chyt/reference/settings.md). |
| `T` with `required = %false` | `Nullable(T)` | If a column of a `T` type is not `required`, it is seen as a Nullable column. |

## Dates and times with time zones { #time-zones }

{% note info "Note" %}

`tz_*` types are experimental. Do not use them in production.

{% endnote %}

In {{product-name}}, each [`tz_*` value](../../../../../user-guide/storage/data-types.md#time_zones) stores two pieces of information.

- A UTC date (`tz_date`, `tz_date32`) or time (`tz_datetime[64]`, `tz_timestamp[64]`).
- A time zone ID.

Two rows in the same `tz_*` column can have the same UTC time but different time zone IDs. ClickHouse stores the time zone in the column metadata, so all rows in a `DateTime[64]` column share one time zone.

Use the [query setting](../../../../../user-guide/data-processing/chyt/reference/settings.md) `chyt.conversion.tz_types_as_tuples` to choose how CHYT reads `tz_*` values.

- **Plain** (`0`, default) returns only the date or time. Use this mode to compare instants regardless of time zone.
- **Tuple** (`1`) returns a named tuple `(value Date[32|Time[64]], tz UInt16)`. The `value` field contains the same date or time as in Plain mode. The `tz` field contains the time zone ID. Use this mode to distinguish values by time zone or preserve the original time zones when copying data.

For example, the table `//tmp/test_tz` has a column named `column` of type `tz_timestamp64`.

```
$ yt query yql 'SELECT * FROM `//tmp/test_tz`' --format dsv
column=2019-01-01T10:00:00.456789,Europe/Moscow
column=2019-01-01T10:00:00.456789,GMT
```

In Plain mode, CHYT returns the same timestamp for both rows. In Tuple mode, it also returns each row's time zone ID.

```
SELECT * FROM `//tmp/test_tz`; -- SETTINGS chyt.conversion.tz_types_as_tuples=0;

column
1	2019-01-01 10:00:00.456789
2	2019-01-01 10:00:00.456789

SELECT * FROM `//tmp/test_tz` SETTINGS chyt.conversion.tz_types_as_tuples=1;

column
1	('2019-01-01 10:00:00.456789', 1)
2	('2019-01-01 10:00:00.456789', 0)
```

The following table shows how CHYT maps each `tz_*` type to a ClickHouse type in each mode.

#|
|| **{{product-name}} type** | **Plain** | **Tuple** ||
|| `tz_date` | `Date` | `Tuple(value Date, tz UInt16)` ||
|| `tz_date32` | `Date32` | `Tuple(value Date32, tz UInt16)` ||
|| `tz_datetime` | `DateTime` | `Tuple(value DateTime, tz UInt16)` ||
|| `tz_datetime64` | `DateTime64(0)` | `Tuple(value DateTime64(0), tz UInt16)` ||
|| `tz_timestamp` | `DateTime64(6)` | `Tuple(value DateTime64(6), tz UInt16)` ||
|| `tz_timestamp64` | `DateTime64(6)` | `Tuple(value DateTime64(6), tz UInt16)` ||
|#

For an `optional(tz_*)` column, let `X` be the corresponding type in the **Plain** column above. Plain mode returns `Nullable(X)`. Tuple mode returns `Tuple(value Nullable(X), tz Nullable(UInt16))` and represents a missing value as `(NULL, NULL)`.

To find missing values in `column`, use the expression for your read mode.

- **Plain** — Use `isNull(column)`.
- **Tuple** — Use `isNull(column.value)`, `isNull(column.tz)`, `isNull(column.1)`, or `isNull(column.2)`.

To convert between time zone names and IDs, see [Time zone names and IDs](../../../../../user-guide/data-processing/chyt/reference/functions.md#timezone_functions).

### Group events by time and time zone { #group-by-time-zone }

Suppose the `event_time` column in `//home/user/events` has type `tz_timestamp`. Two events occurred at the same instant, one with the time zone `GMT` and the other with `Europe/Moscow`. In Plain mode, the query groups both events into one row with `events = 2`.

```sql
SELECT event_time, count() AS events
FROM `//home/user/events`
GROUP BY event_time
SETTINGS chyt.conversion.tz_types_as_tuples = 0
```

In Tuple mode, grouping by both fields produces two rows with `events = 1` each. [`YTTzName`](../../../../../user-guide/data-processing/chyt/reference/functions.md#timezone_functions) converts each ID to the corresponding time zone name.

```sql
SELECT event_time.value, YTTzName(event_time.tz) AS zone, count() AS events
FROM `//home/user/events`
GROUP BY event_time.value, event_time.tz
SETTINGS chyt.conversion.tz_types_as_tuples = 1
```

To group events by instant in Tuple mode, omit `zone` from `SELECT` and `event_time.tz` from `GROUP BY`.

```sql
SELECT event_time.value, count() AS events
FROM `//home/user/events`
GROUP BY event_time.value
SETTINGS chyt.conversion.tz_types_as_tuples = 1
```

### Copy values with time zones { #copy-time-zones }

Each copy example starts with the same two rows in `//tmp/test_tz`.

```sql
SELECT * FROM `//tmp/test_tz` SETTINGS chyt.conversion.tz_types_as_tuples=1;

column
1	('2019-01-01 10:00:00.456789', 1)
2	('2019-01-01 10:00:00.456789', 0)
```

To preserve time zone IDs when copying values into an existing `tz_*` column, enable Tuple mode in `INSERT INTO … SELECT`.

```sql
INSERT INTO `//tmp/test_tz` (column)
SELECT column FROM `//tmp/test_tz`
SETTINGS chyt.conversion.tz_types_as_tuples=1
;

SELECT * FROM `//tmp/test_tz` SETTINGS chyt.conversion.tz_types_as_tuples=1;

column
1	('2019-01-01 10:00:00.456789', 1)
2	('2019-01-01 10:00:00.456789', 0)
3	('2019-01-01 10:00:00.456789', 1)
4	('2019-01-01 10:00:00.456789', 0)
```

In Plain mode, CHYT uses the time zone specified in the ClickHouse type. If the type doesn't specify a time zone, CHYT uses the server's default time zone.

```sql
INSERT INTO `//tmp/test_tz` (column)
SELECT column FROM `//tmp/test_tz`
; -- SETTINGS chyt.conversion.tz_types_as_tuples=0

SELECT * FROM `//tmp/test_tz` SETTINGS chyt.conversion.tz_types_as_tuples=1;

column
1	('2019-01-01 10:00:00.456789', 1)
2	('2019-01-01 10:00:00.456789', 0)
3	('2019-01-01 10:00:00.456789', 1)
4	('2019-01-01 10:00:00.456789', 1)
```

When writing to an optional column in Tuple mode, supply both tuple fields or set both to `NULL`. The second statement fails because only the time zone ID is `NULL`.

```
INSERT INTO `//tmp/test_tz` (column)
SETTINGS chyt.conversion.tz_types_as_tuples=1
VALUES (tuple(NULL, NULL)), (tuple(toDateTime64(now(), 6), toUInt16(0)))
; -- ok

INSERT INTO `//tmp/test_tz` (column)
SETTINGS chyt.conversion.tz_types_as_tuples=1
VALUES (tuple(toDateTime64(now(), 6), NULL))
;
Received exception from server (version 25.3.15):
Code: 1001. DB::Exception: Received from ::1:4244. DB::Exception: NYT::TErrorException: Cannot convert time zone tuple because both tuple elements must be NULL or be present
```

## Composite data types

Useful links:
- [{{product-name}} type system](../../../../../user-guide/storage/objects.md).

In {{product-name}}, the following composite data types are available: lists, dicts, optional types, structures, and tuples. By default, composite values are seen by the CH engine in the same way as the `Any` type, i.e. as a YSON string.

If you configure the `chyt.composite.enable_conversion` setting to 1, CHYT starts converting composite types (specified in the schema, that is, having the `type_v3` type) into the corresponding ClickHouse composite types.

Query example:

```bash
# A query with no composite type conversion enabled. Composite types
# are seen as strings in binary YSON.
yt --proxy <cluster_name> clickhouse execute 'select * from `//home/user/sample_table_composite`' --format Vertical
Row 1:
──────
list:   [foo;bar;]
dict:   [(binary unreadable characters)]
struct: [(binary unreadable characters)]

Row 2:
──────
list:   []
dict:   []
struct: [(binary unreadable characters)]

# A query with enabled conversion.
yt --proxy <cluster_name> clickhouse execute 'select * from `//home/user/sample_table_composite`' --format Vertical --setting chyt.composite.enable_conversion=1 --format Vertical
Row 1:
──────
list:   ['foo','bar']
dict:   [('key1',42),('key2',-17)]
struct: (3.14,'pi')

Row 2:
──────
list:   []
dict:   []
struct: (0,'')

```

Unfortunately, the ClickHouse and {{product-name}} type systems are quite different as far as composite data types are concerned. Below are the main differences.

### Optional types { #optional }

In the {% if audience == "internal" %}Yandex{% else %}{{product-name}}{% endif %} type system, any type `T` can be made optional by surrounding it with `optional<T>`, for example, `optional<optional<int64>>`, `optional<list<string>>`, and `optional<tuple<int64, string>>` data types are possible.

In ClickHouse, placing values into `Nullable` is very limited. In particular, you cannot place into `Nullable`:
- The type that is already `Nullable`.
- `Array`.
- `Tuple`.

Thus, none of the three examples of types above have their own representation in the ClickHouse type system.

To process such types in CHYT, the following conversion is used.

If type `T` corresponds to type `T'` of the ClickHouse type system and type `Nullable(T')` does not exist in CH, `optional<T>` is mapped to `T'` replacing null with the default value for `T'`. Examples:

- `optional<optional<int64>>` is mapped to `Nullable(Int64)`, with two types of different initial `null` merged into one.

- `optional<list<string>>` is mapped to `Array(String)`, with initial `null` turning into empty array `[]`.

- `optional<tuple<int64, string>>` is mapped to `Tuple(Int64, String)`, with initial `null` turning into a tuple of two default values for Int64 and String, i.e. tuple `(0, '')`.

### Dicts { #dict }

In the Yandex type system, for any two types `K` and `V` you can make type `dict<K, V>`. ClickHouse has nothing like dicts, so `dict<K, V>` is mapped to `Array(Tuple(K', V'))`.

See a query example above: the first value in the `dict` column contains the `{'key1' -> 42, 'key2' -> -17}` dict.

### Tuples { #tuple }

Yandex type system tuples are mapped to ClickHouse tuples in a trivial way.

### Structures { #structures }

Structures from the Yandex type system could be mapped to named CH tuples (`Named Tuple`) CH. Unfortunately, ClickHouse has problems with supporting named tuples. They are now supported only on the external level of the complex type description (see the relevant [issue](https://github.com/ClickHouse/ClickHouse/issues/15587)). As a result, you cannot place `Named Tuple` inside, for example, a list. To simplify the current implementation, the decision was made to map the structures to regular tuples.

Thus, you can work with structures as with tuples, i.e. you can get elements from them by index through `.1`, `.2`, and so on or using the `tupleElement` function:

```bash
 yt --proxy <cluster_name> clickhouse execute 'select toTypeName(struct), struct.1, struct.2  from `//home/user/sample_table_composite`' --format Vertical --setting chyt.composite.enable_conversion=1
Row 1:
──────
toTypeName(struct):      Tuple(Float64, String)
tupleElement(struct, 1): 3.14
tupleElement(struct, 2): pi

Row 2:
──────
toTypeName(struct):      Tuple(Float64, String)
tupleElement(struct, 1): 0
tupleElement(struct, 2):

```

### Tagged types { #tagged }

`Tagged` types from the general Yandex type system are mapped to the corresponding types without a tag. The tag information is lost.

### Variants, Named variants, Any { #var-any }

Variants and named variants are not supported. Their display logic is the same as if there is a value of the `Any` type somewhere inside a composite type. Any value of the `Variant`, `Named Variant`, or `Any` type simply turns into a YSON string with a value representation.

## Tips for working with insufficiently schematized data { #schema }

Below are a few methods to get around some data type problems.

Many tables contain dates and times in text or numeric representation (for example, in ISO or Unix ts format). To convert them to a **time** data type, you can use the standard [ClickHouse functions for working with date and time](https://clickhouse.com/docs/{{lang}}/sql-reference/functions/date-time-functions), [reinterpret](https://clickhouse.com/docs/{{lang}}/sql-reference/functions/type-conversion-functions/#reinterpretasdate), and [CAST](https://clickhouse.com/docs/{{lang}}/sql-reference/functions/type-conversion-functions/#type_conversion_function-cast).


{{product-name}} has historically used the `Any` data type for working with composite data (arrays, dicts, structures). Despite the appearance of composite type support in the {{product-name}} type system, a lot of old data still remains represented in `Any`: it will be available as a binary YSON to the ClickHouse engine.

However, `Any` representation as a binary YSON means almost nothing for the ClickHouse engine, since YSON support is not built into ClickHouse. ClickHouse interprets such data simply as a binary string with a custom format. Therefore, the ClickHouse and {{product-name}} compatibility layer provides a number of auxiliary functions that enable you to address over a YSON structure using the [YPath language](../../../../../user-guide/storage/yson-docs.md). And also interpret its nodes as primitive {{product-name}} types (`Int64`, `UInt64`, `Double`, or `Boolean`), strings (`String`), or lists of primitive {{product-name}} types (`Array(Int64)`, `Array(UInt64)`, `Array(Double)`, or `Array(Boolean)`) with the conversion into the corresponding built-in ClickHouse type. For more information about these functions, see [Functions for working with YSON](../../../../../user-guide/data-processing/chyt/reference/functions.md#yson_functions).

{% note warning "Attention" %}

Conversion from {{product-name}} representation to ClickHouse representation will inevitably result in longer query execution time.

{% endnote %}

