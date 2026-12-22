#pragma once

namespace NYql::NYtflow {

enum class EPipelineCreateMode {
    Replace /* "replace" */,
    FailIfExists /* "fail_if_exists" */,
    SkipIfExists /* "skip_if_exists" */,
    UpdateOnly /* "update_only" */,
};

} // namespace NYql::NYtflow
