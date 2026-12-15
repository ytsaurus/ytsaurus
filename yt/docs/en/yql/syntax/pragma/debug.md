# Debugging and service pragmas {#debug}

## config.flags("ValidateUdf", "Lazy") {#validate-udf}

Checks whether UDF results match the declared signature. By default, validation is disabled (`None`). `Lazy` checks values as the query accesses them. `Greedy` also forces lazy containers to materialize.

## config.flags("Diagnostics") {#diagnostics}

Requests diagnostic information from YQL as an additional query result. Diagnostics are disabled by default.

## DebugPositions {#debug-positions}

Disables deduplication for expressions that can fail, such as `Ensure`, `Unwrap`, and UDF calls. This can slow down the query but helps pinpoint the expression that caused a runtime error.

## UdfBridge {#udf-bridge}

`PRAGMA UdfBridge;` runs UDFs in a separate process. This helps identify which library crashed or violated the UDF calling protocol. The query may run more slowly.

The execution environment must have `udf_bridge` configured. If Query Tracker reports `udf_bridge is not available`, remove the pragma from the query.

## config.flags("LLVM") {#llvm}

Sets LLVM compilation options for computations. The second argument is an options string. If you omit it, YQL passes an empty string. To disable LLVM compilation, use `PRAGMA config.flags("LLVM", "OFF");`.

## config.flags("LLVM_OFF") {#llvm-off}

`PRAGMA config.flags("LLVM_OFF");` disables LLVM compilation. It's shorthand for `PRAGMA config.flags("LLVM", "OFF");`.

## config.flags("UdfSupportsYield") {#udf-supports-yield}

Tells the optimizer whether scripting UDFs can handle a `yield` signal when reading stream arguments. This signal indicates that the next batch of data isn't ready yet.

If the UDFs can't handle this signal, use `PRAGMA config.flags("UdfSupportsYield", "false");`. Omitting the second argument is equivalent to passing `"true"`.
