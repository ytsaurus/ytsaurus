#pragma once

#include <yt/yt/flow/library/cpp/misc/compact_unversioned_owning_row.h>

#include <CXX/Objects.hxx>

namespace NYT::NFlow::NPythonCompanion {

////////////////////////////////////////////////////////////////////////////////

void InitRowTypes(Py::Dict module);

TCompactUnversionedOwningRow DecodeRow(TRef data);

Py::Object WrapRow(const TCompactUnversionedOwningRow& row);
TCompactUnversionedOwningRow UnwrapRow(const Py::Object& row);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
