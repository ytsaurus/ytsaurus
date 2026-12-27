#pragma once

#include "private.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/row_batch.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

// To better understand how CH->YT types conversion happen inside CHYT imagine the following query:
// ```sql
// INSERT INTO `//path/to/yt/table_2` -- table_2 schema: [timestamp64]
// SELECT * FROM `//path/to/yt/table_1` -- table_1 schema: [datetime64]
// ```
//
// First, both YT schemas are converted to compatible CH types:
// YT{table_2 [timestamp64]} -> CH{table_2 [DateTime64(6)]}
// YT{table_1 [datetime64 ]} -> CH{table_1 [DateTime64(0)]}
//
// Then, CH engine itself converts types from the source ones to the target ones:
// table1{DateTime64(0)} -> table2{DateTime64(6)} (in this case numeric values of DateTime64(0) are multiplied by 10 ** 6)
//
// Then the target CH types are converted to the target YT types: CH{table_2 [DateTime64(6)]} -> YT{table_2 [timestamp64]}.
//
// To summarize, conversion steps are:
// (1) convert all YT schemas to CH compatible types (done by CHYT)
// (2) perform CH-internal conversion if needed (done by CH itself)
// (3) convert the resulting CH types back to the target YT types (done by CHYT)
//
// There are 3 ways such a conversion could happen:
// 1. Plain CH data -> YT data. E.g.
// ```sql
// INSERT INTO `//path/to/yt/table` (datetime64_column)
// VALUES (toDateTime64(now(), 6));
// ```
// (1) source schema is CH's own [DateTime64(6)], target schema is YT{[datetime64]} -> CH{[DateTime64(0)]}
// (2) DateTime64(6) gets converted inside the CH engine to DateTime64(0), also performing all values compatibility checks
// (3) DateTime64(0) then gets converted to YT's datetime64 and data gets written to YT
//
// However, one CH type could be fully compatible with multiple YT types:
// INSERT INTO `//path/to/yt/table` /* datetime64    */ (column) VALUES (toDateTime64(now(), 0));
// INSERT INTO `//path/to/yt/table` /* tz_datetime64 */ (column) VALUES (toDateTime64(now(), 0));
//
// INSERT INTO `//path/to/yt/table` /* timestamp64 */ (column) VALUES (toDateTime64(now(), 6));
// INSERT INTO `//path/to/yt/table` /* timestamp   */ (column) VALUES (toDateTime64(now(), 6));
//
// This is where |logicalTypeHint| comes in, telling the converter the precise target type:
// ```cpp
// CreateConverter({/*CH's*/ DateTime64(6), /*YT's*/ datetime64})
// CreateConverter({/*CH's*/ DateTime64(6), /*YT's*/ tz_datetime64})
// ```
//
// 2. YT types -> CH types -> YT types (with hint). E.g.
// ```sql
// INSERT INTO `//path/to/yt/table_2`
// SELECT * FROM `//path/to/yt/table_1`
// ```
// (1) YT{table_1[col1(tz_datetime64),  col2(Int8), col3(Utf8)]} -> CH{table_1[col1(DateTime64(0)), col2(Int8), col3(String)]}
//     YT{table_2[col1(tz_timestamp64), col2(Int8), col3(Utf8)]} -> CH{table_2[col1(DateTime64(6)), col2(Int8), col3(String)]}
// (2) [col1(DateTime64(0)), col2(Int8), col3(String)] -> are convertible to -> [col1(DateTime64(6)), col2(Int8), col3(String)]
// (3) the final conversion will be performed with the target schema's types as hints:
//     CreateConverter({/*CH's*/ DateTime64(6), /*YT's*/ tz_timestamp64})
//     CreateConverter({/*CH's*/ Int8,          /*YT's*/ Int8})
//     CreateConverter({/*CH's*/ String,        /*YT's*/ Utf8})
//
// 3. YT types -> CH types -> YT types (no hint)
// ```sql
// CREATE TABLE `//path/to/yt/table_2` table_2 AS
// SELECT * FROM `//path/to/yt/table_1`
// ```
// This case is similar to the previous one, but since there's no already constructed table the resulting types are taken
// as ones produced from the CH types:
// (1) YT{table_1[col1(tz_datetime64), col2(Int8), col3(Utf8)]} -> CH{table_1[col1(DateTime64(0)), col2(Int8), col3(String)]}
// (2) no-op
// (3) CH{[col1(DateTime64(0)), col2(Int8), col3(String)]} -> YT{[col1(datetime64), col2(Int8), col3(Utf8)]}
// Note that the resulting type doesn't marked as tz_*
//
// P.S. If no hint is given, timezone-ness of a type could still be preserved. E.g.
// CH's toDateTime64(now(), 6) -> gets converted to -> YT's timestamp64
// CH's toDateTime64(now(), 6, 'Europe/Moscow') -> gets converted to -> YT's tz_timestamp64, since the CH's type is
// marked as having a timezone

////////////////////////////////////////////////////////////////////////////////

// Note: in normal situation you should not use this class directly. Use one of the
// helpers from conversion.h.

//! This class serves for two purposes.
//!
//! First is obvious: if you have a bunch of data represented as a CH column, you may
//! feed it to the converter and flush result as a range of unversioned values.
//! If resulting type is string-like, string data is owned either by converter or by
//! the original column.
//!
//! Second is less obvious: even if you do not care about actual conversion, but rather
//! interested in performing data type conversion (DB::DataTypePtr -> TLogicalTypePtr),
//! you may instantiate this class and access GetLogicalType().
class TCHToYTConverter
{
public:
    TCHToYTConverter(
        DB::DataTypePtr dataType,
        TConversionSettingsPtr settings,
        NTableClient::TLogicalTypePtr logicalTypeHint = {});

    TCHToYTConverter(TCHToYTConverter&& other);

    ~TCHToYTConverter();

    //! Convert CH column to range of unversioned values. All values will have
    //! id = 0. Values are valid until next call of this method.
    NTableClient::TUnversionedValueRange ConvertColumnToUnversionedValues(
        const DB::ColumnPtr& column);

    NTableClient::TLogicalTypePtr GetLogicalType() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
