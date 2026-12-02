BUNDLE(yt/python/yt/local/bin/yt_local_native_make NAME yt_local)

PEERDIR(
    yt/python/yt/environment/bin/yt_env_watcher_make
)

IF (OS_DARWIN)
    PEERDIR(build/platform/clang)
    BUNDLE(yt/yt/server/all NAME ytserver-all.unstripped)
    # These programs start for each job. Use their standalone binaries to avoid loading the full server.
    BUNDLE(yt/yt/server/exec/bin NAME ytserver-exec)
    BUNDLE(yt/yt/server/job_proxy/bin NAME ytserver-job-proxy)
    BUNDLE(yt/yt/server/tools/bin NAME ytserver-tools)
    EXPLICIT_OUTPUTS(ytserver-all yt_local ytserver-exec ytserver-job-proxy ytserver-tools)
    # Keep the packaged Mach-O small without modifying the cached build artifact.
    RUN_PYTHON3(
        ${ARCADIA_ROOT}/yt/packages/latest/strip_server.py ${CLANG_RESOURCE_GLOBAL}/bin/llvm-strip ${BINDIR}/ytserver-all.unstripped
            ${BINDIR}/ytserver-all
        IN ${BINDIR}/ytserver-all.unstripped
        OUT ytserver-all
    )
ELSE()
    BUNDLE(yt/yt/server/all NAME ytserver-all)
ENDIF()
