#pragma once

#ifndef SIMPLE_EXTERNAL_STATE_MANAGER_INL_H_
    #error "Direct inclusion of this file is not allowed, include simple_external_state_manager.h"
    // For the sake of sane code completion.
    #include "simple_external_state_manager.h"
#endif

#include <yt/yt/client/table_client/row_buffer.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class T>
T TSimpleExternalState::GetColumnValue(TStringBuf columnName) const
{
    return NTableClient::FromUnversionedValue<T>(GetColumn(columnName));
}

template <class T>
T TSimpleExternalState::GetColumnValue(int columnId) const
{
    return NTableClient::FromUnversionedValue<T>(GetColumn(columnId));
}

template <class T>
void TSimpleExternalState::SetColumnValue(TStringBuf columnName, const T& value)
{
    SetColumnValue(GetColumnIndex(columnName), value);
}

template <class T>
void TSimpleExternalState::SetColumnValue(int columnId, const T& value)
{
    if constexpr (std::convertible_to<const T&, TStringBuf>) {
        SetColumn(columnId, NTableClient::MakeUnversionedStringValue(value));
    } else {
        constexpr bool Inline = NTableClient::TUnversionedValueConversionTraits<T>::Inline;
        auto buffer = Inline ? nullptr : New<NTableClient::TRowBuffer>();
        SetColumn(columnId, NTableClient::ToUnversionedValue(value, buffer));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
