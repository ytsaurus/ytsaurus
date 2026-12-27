LIBRARY()

PEERDIR(
    contrib/ydb/core/protos
)

RUN_PROGRAM(
    contrib/ydb/core/tx/schemeshard/generated/codegen
        dispatch_op.h.in
        dispatch_op.h
        operation_registry.h.in
        operation_registry.h
    IN dispatch_op.h.in operation_registry.h.in
    OUT dispatch_op.h operation_registry.h
    OUTPUT_INCLUDES
        contrib/ydb/core/protos/flat_scheme_op.pb.h
        contrib/ydb/core/protos/schemeshard/operations.pb.h
)

END()

RECURSE(
    codegen
)
