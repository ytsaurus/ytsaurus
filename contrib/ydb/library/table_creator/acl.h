#pragma once

#include <contrib/ydb/library/aclib/aclib.h>

namespace NKikimr::NTableCreator {

NACLib::TDiffACL MakeTableUseACL(bool interruptInheritance, const TVector<TString>& allowedSids);

}   // namespace NKikimr::NTableCreator
