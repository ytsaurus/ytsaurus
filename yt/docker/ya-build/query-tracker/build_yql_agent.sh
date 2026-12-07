#!/usr/bin/env bash

# This script builds artifacts required for the yql agent. It uses docker to build system python udfs.

# Required environment variables:
# YTSAURUS_SOURCE_PATH - path to the ytsaurus source root. Needed to build yql agent.
# YQL_BUILD_PATH - path to the build directory. All artifacts will be placed here.
# BUILD_FLAGS - flags to pass to ya make when building.

set -eux
shopt -s expand_aliases

build_python_udfs="yes"

print_usage() {
    cat << EOF
Usage: $0 [-h|--help]
          [--build-python-udfs (default: $build_python_udfs)]
EOF
    exit 1
}

# Parse options
while [[ $# -gt 0 ]]; do
    key="$1"
    case $key in
        --build-python-udfs)
        build_python_udfs="$2"
        shift 2
        ;;
        -h|--help)
        print_usage
        shift
        ;;
        *)  # unknown option
        echo "Unknown argument $1"
        print_usage
        ;;
    esac
done

export YTSAURUS_SOURCE_PATH=$(realpath $YTSAURUS_SOURCE_PATH)
export YQL_BUILD_PATH=$(realpath $YQL_BUILD_PATH)

mkdir -p $YQL_BUILD_PATH

CORE_TARGETS=(
    # Build yql agent binary.
    "${YTSAURUS_SOURCE_PATH}/yt/yql/agent/bin"

    # Build qtworker and additional tools.
    "${YTSAURUS_SOURCE_PATH}/yt/yql/tools/qtworker"
    "${YTSAURUS_SOURCE_PATH}/yql/essentials/tools/udf_resolver"
    "${YTSAURUS_SOURCE_PATH}/yql/essentials/tools/udf_dep_stub"
    "${YTSAURUS_SOURCE_PATH}/yt/yql/tools/udf_admin"

    # Build mrjob binary.
    "${YTSAURUS_SOURCE_PATH}/yt/yql/tools/mrjob"
    
    # Build mrjob udfs.
    "${YTSAURUS_SOURCE_PATH}/contrib/libs/libidn/dynamic"
    "${YTSAURUS_SOURCE_PATH}/contrib/libs/libiconv/dynamic"
    
    # Build required binaries and libraries
    "${YTSAURUS_SOURCE_PATH}/yt/yql/dq_vanilla_job"
    "${YTSAURUS_SOURCE_PATH}/yt/yql/dq_vanilla_job.lite"
    "${YTSAURUS_SOURCE_PATH}/yql/essentials/udfs/logs/dsv"
    "${YTSAURUS_SOURCE_PATH}/yt/yql/udfs/yt_clickhouse"
    "${YTSAURUS_SOURCE_PATH}/contrib/ydb/library/yql/udfs/common/clickhouse/client"
)

${YTSAURUS_SOURCE_PATH}/ya make -T ${BUILD_FLAGS} --ignore-recurses --output=${YQL_BUILD_PATH} "${CORE_TARGETS[@]}"

# Build common yql udfs.
TRUSTED_UDF_NAMES=(
    datetime2
    digest
    file
    histogram
    hyperloglog
    hyperscan
    ip_base
    json2
    math
    pire
    protobuf
    re2
    set
    stat
    string
    top
    topfreq
    unicode_base
    url_base
    vector
    yson2
)

# Other bundled UDFs are treated as user-defined code.
USER_UDF_NAMES=(
    compress_base
    streaming
)

TARGETS=()
for udf in "${TRUSTED_UDF_NAMES[@]}" "${USER_UDF_NAMES[@]}"; do
    TARGETS+=("${YTSAURUS_SOURCE_PATH}/yql/essentials/udfs/common/${udf}")
done

${YTSAURUS_SOURCE_PATH}/ya make -T ${BUILD_FLAGS} --ignore-recurses -DSTRIP=yes --output=${YQL_BUILD_PATH} "${TARGETS[@]}"

if [[ "$BUILD_FLAGS" != *"--bazel-remote-put"* ]]; then
    for udf_name in "${TRUSTED_UDF_NAMES[@]}" "${USER_UDF_NAMES[@]}"; do
        strip --remove-section=.gnu_debuglink ${YTSAURUS_SOURCE_PATH}/yql/essentials/udfs/common/${udf_name}/*.so
    done
fi

if [ "$build_python_udfs" == "yes" ]; then
  # Build yql system python udfs inside a docker container.
  # Extra docker mounts (e.g. the host ya cache/token) are provided by the caller via EXTRA_MOUNTS.
  # YT_TOKEN, if set, lets ya use a YT cache from BUILD_FLAGS; docker skips it when unset.
  docker container run --rm --name yql-python-udfs-build \
    -v $YTSAURUS_SOURCE_PATH:/ytsaurus \
    -v $YQL_BUILD_PATH:/yql_build \
    ${EXTRA_MOUNTS:-} \
    --env YTSAURUS_SOURCE_PATH=/ytsaurus \
    --env YQL_BUILD_PATH=/yql_build \
    --env "BUILD_FLAGS=$BUILD_FLAGS" \
    --env YT_TOKEN \
    ghcr.io/ytsaurus/build-env:latest \
    /bin/bash -c \
    "/ytsaurus/yt/docker/ya-build/query-tracker/build_system_python_udfs.sh"
fi

# Change ownership of files to the current user. Useful if building locally.
if [ $(id -u) -ne 0 ]; then
  sudo chown -R $(id -u):$(id -g) $YQL_BUILD_PATH
fi

# Copy shared libraries into user and trusted directories.
shared_libraries_dir=${YQL_BUILD_PATH}/yql_shared_libraries/yql
trusted_udfs_dir=${shared_libraries_dir}/trusted_udfs
mkdir -p "${trusted_udfs_dir}"
if [[ "$BUILD_FLAGS" != *"--bazel-remote-put"* ]]; then
    find "${YQL_BUILD_PATH}" -path "${shared_libraries_dir}" -prune -o \
        -name 'lib*.so' ! -name 'libyql_udf_dep_stub.so' -print0 \
        | xargs -0 -r -I '{}' cp -n '{}' "${shared_libraries_dir}"

    for udf_name in "${TRUSTED_UDF_NAMES[@]}"; do
        udf_library_name=lib${udf_name%_base}_udf.so
        mv "${shared_libraries_dir}/${udf_library_name}" "${trusted_udfs_dir}"
    done
    mv "${shared_libraries_dir}/libclickhouse_udf.so" \
        "${shared_libraries_dir}/libclickhouse_client_udf.so" "${trusted_udfs_dir}"
fi
