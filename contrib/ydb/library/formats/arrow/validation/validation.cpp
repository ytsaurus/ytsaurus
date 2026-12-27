#include "validation.h"

#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow {

void TStatusValidator::Validate(const arrow::Status& status) {
    YDB_LOG_VERIFY(status.ok(),
        {"problem", status});
}

void TStatusValidator::ValidateOrThrow(const arrow::Status& status) {
    YDB_LOG_VERIFY_OR_THROW(status.ok(),
        {"problem", status});
}

}
