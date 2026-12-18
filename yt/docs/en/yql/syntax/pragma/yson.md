# Yson

Yson pragmas define default settings for explicit and implicit [Yson UDF calls](../../udf/list/yson.md). For more information, see the [Yson::Options](../../udf/list/yson.md#ysonoptions) section.

Yson pragmas apply to subsequent expressions up to the end of the module.

## yson.AutoConvert {#autoconvert}

| Value type | By default |
| --- | --- |
| Flag | false |

Automatically converts values to the required data type in explicit and implicit Yson UDF calls. Without a value or with the `"true"` value, the pragma enables the conversion; with the `"false"` value, it disables it.

## yson.Strict {#strict}

| Value type | By default |
| --- | --- |
| Flag | true |

Strict mode control in all Yson UDF calls, including implicit calls. Empty or `"true"` value enables strict mode. If the value is `"false"`, strict mode is disabled.

## yson.DisableStrict

| Value type | By default |
| --- | --- |
| Flag | false |

An inverted version of `yson.Strict`. Empty or `"true"` value disables strict mode. If the value is `"false"`, strict mode is enabled.

## yson.CastToString and yson.DisableCastToString {#cast-to-string}

| Arguments | Allowed in project settings |
| --- | --- |
| Optional boolean value | Yes |

`PRAGMA yson.CastToString;` allows `CAST` to convert `Yson` to `String`. YQL warns that the conversion is ambiguous. With `PRAGMA yson.DisableCastToString;`, this conversion causes a type check error.

Without a value or with the `"true"` value, the `yson.CastToString` pragma allows `CAST` to convert `Yson` to `String`, while `yson.DisableCastToString` forbids it. The `"false"` value inverts the effect of each of these pragmas.

To get the byte representation of a value, use [`ToBytes`](../../builtins/basic.md#to-from-bytes). To extract a string from YSON, use [`Yson::ConvertToString`](../../udf/list/yson.md#ysonconvertto).
