#!/bin/bash -e
# Usage:
#   run_tests.sh unittests [--build-path P] [--jobs N] [unittester-name ...]
#   run_tests.sh prepare
#   run_tests.sh integration
#   run_tests.sh python [pytest-args ...]
#   run_tests.sh flow [--ci|--all|pytest-targets ...]

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SOURCE_ROOT="$(cd "${SCRIPT_DIR}/../../../" && pwd)"

retry() {
    local retries=3
    local count=0
    until "$@"; do
        local exit_code=$?
        count=$((count + 1))
        if [ ${count} -lt ${retries} ]; then
            echo "Attempt ${count} failed with exit code ${exit_code}. Retrying..."
        else
            echo "Attempt ${count} failed with exit code ${exit_code}. No more retries."
            return ${exit_code}
        fi
    done
    return 0
}

run_gtest() {
    local report="$1"
    shift
    # A crashed retry must not leave the preceding attempt's failures in the report.
    rm -f "${report}"
    local filter=()
    if [[ ${YT_CMAKE_BLACKHOLE_NETNS:-} == 1 && ${1##*/} == unittester-core-bus-tcp ]]; then
        local blackhole_tests=TBusTest.BlackHole:TSslTest.BlackHole
        local blackhole_report="${report%.xml}-blackhole.xml"
        rm -f "${blackhole_report}"
        # A TCP socket filter requires CAP_NET_ADMIN in the user namespace that owns the socket's network namespace.
        unshare --user --map-root-user --net sh -ec 'ip link set lo up; exec "$@"' sh \
            "$@" --gtest_filter="${blackhole_tests}" --gtest_output="xml:${blackhole_report}" || return $?
        filter=(--gtest_filter="-${blackhole_tests}")
    fi
    "$@" "${filter[@]}" --gtest_output="xml:${report}"
}

setup_pytest_env() {
    export SOURCE_ROOT
    export BUILD_ROOT="$(realpath ../build)"
    export PYTHON_ROOT="$(realpath ../python)"
    export VIRTUALENV_PATH="$(realpath ../venv)"
    export TESTS_SANDBOX="$(realpath ../tests_sandbox)"
    source "${VIRTUALENV_PATH}/bin/activate"
}

run_unittest() {
    local binary="$1" report="$2"
    local name="${binary##*/}"
    echo "Running ${binary}"
    if [[ ${name} == unittester-* ]]; then
        retry run_gtest "${report}" "${binary}"
    else
        retry "${binary}"
    fi
}

cmd_unittests() (
    set -x
    local build_path="" jobs=1
    local binaries=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --build-path) build_path="$2"; shift 2;;
            --jobs)
                jobs="${2:-}"
                [[ ${jobs} =~ ^[1-9][0-9]*$ ]] || { echo "--jobs requires a positive integer" >&2; return 2; }
                shift 2;;
            *) binaries+=("./$1"); shift;;
        esac
    done

    [ -n "${build_path}" ] && cd "${build_path}"
    local reports
    reports=$(realpath "${YT_CMAKE_TEST_REPORTS_DIR:-.}")
    local binary
    if (( ${#binaries[@]} == 0 )); then
        local skip_unittests=(
            '^[.]/contrib/ydb/'
            unittester-containers
            unittester-library-s3
            unittester-library-ytprof
            library-cpp-logger-global
            yt-cpp-mapreduce
        )
        local skip_unittests_re pattern
        skip_unittests_re=$(IFS='|'; echo "${skip_unittests[*]}")
        for pattern in 'unittester-*' '*-ut'; do
            while IFS= read -r -d '' binary; do
                [[ ${binary} =~ (${skip_unittests_re}) ]] || binaries+=("${binary}")
            done < <(find . -name "${pattern}" -type f -print0)
        done
    fi

    if (( jobs == 1 || ${#binaries[@]} < 2 )); then
        for binary in "${binaries[@]}"; do
            run_unittest "${binary}" "${reports}/junit-${binary##*/}.xml" || return $?
        done
        return 0
    fi

    local work_dir build_root="${PWD}"
    work_dir=$(mktemp -d)
    trap 'rm -rf -- "${work_dir}"' EXIT
    local index pid name report status=0 pids=()
    local -A seen_names=()
    for index in "${!binaries[@]}"; do
        while (( $(jobs -pr | wc -l) >= jobs )); do
            # Collect exit codes by PID below, including children that finish before wait -n.
            wait -n || :
        done
        [[ -s ${work_dir}/failed ]] && break
        binary="${binaries[index]}"
        name="${binary##*/}"
        report="${reports}/junit-${name}.xml"
        if [[ -n ${seen_names[${name}]:-} ]]; then
            report="${reports}/junit-repeat-${index}-${name}.xml"
        fi
        seen_names[${name}]=1
        (
            mkdir "${work_dir}/${index}"
            trap 'rm -rf -- "${work_dir}/${index}"' EXIT
            cd "${work_dir}/${index}"
            run_unittest "${build_root}/${binary#./}" "${report}" || {
                status=$?
                printf '%s failed (exit %d)\n' "${binary}" "${status}" >> "${work_dir}/failed"
                exit "${status}"
            }
        ) &
        pids+=("$!")
    done
    for pid in "${pids[@]}"; do
        wait "${pid}" || status=$?
    done
    if [[ -s ${work_dir}/failed ]]; then
        cat "${work_dir}/failed" >&2
    fi
    return "${status}"
)

cmd_prepare() {
    setup_pytest_env

    mkdir -p "${PYTHON_ROOT}"

    pip3 install -e "${SOURCE_ROOT}/yt/python/packages"

    if [ ! -d "${PYTHON_ROOT}/yt" ]; then
        generate_python_proto \
            --source-root "${SOURCE_ROOT}" \
            --output "${PYTHON_ROOT}"

        prepare_python_modules \
            --source-root "${SOURCE_ROOT}" \
            --build-root "${BUILD_ROOT}" \
            --output-path "${PYTHON_ROOT}" \
            --prepare-bindings-libraries
    fi

    mkdir -p "${BUILD_ROOT}/yt/yt/packages/tests_package/"
    ln -sf "${BUILD_ROOT}/yt/yt/server/all/ytserver-all" "${BUILD_ROOT}/yt/yt/packages/tests_package/ytserver-all"

    mkdir -p "${BUILD_ROOT}/yt/python/yt/environment/bin/"
    ln -sf "${SOURCE_ROOT}/yt/python/yt/environment/bin/yt_env_watcher" "${BUILD_ROOT}/yt/python/yt/environment/bin/yt_env_watcher"

    mkdir -p "${BUILD_ROOT}/yt/yt/tools/prepare_scheduling_usage/"
    ln -sf "${SOURCE_ROOT}/yt/yt/tools/prepare_scheduling_usage/__main__.py" "${BUILD_ROOT}/yt/yt/tools/prepare_scheduling_usage/prepare_scheduling_usage"

    pip3 install -r "${SOURCE_ROOT}/yt/yt/scripts/pytest_requirements.txt"
}

cmd_integration() {
    cmd_prepare
    cd "${SOURCE_ROOT}/yt/yt/tests/integration"
    local report_args=()
    if [ -n "${YT_CMAKE_TEST_REPORTS_DIR:-}" ]; then
        report_args=(--junitxml="${YT_CMAKE_TEST_REPORTS_DIR}/pytest-integration.xml")
    fi
    ./run_tests.sh -m opensource "${report_args[@]}"
}

cmd_python() {
    cmd_prepare
    cd "${PYTHON_ROOT}"

    export PYTHONPATH="${PYTHON_ROOT}"
    export YT_BUILD_ROOT="${BUILD_ROOT}"
    export YT_TESTS_SANDBOX="${TESTS_SANDBOX}"

    local core_report_args=()
    local wrapper_report_args=()
    if [ -n "${YT_CMAKE_TEST_REPORTS_DIR:-}" ]; then
        core_report_args=(--junitxml="${YT_CMAKE_TEST_REPORTS_DIR}/pytest-python-core.xml")
        wrapper_report_args=(--junitxml="${YT_CMAKE_TEST_REPORTS_DIR}/pytest-python-wrapper.xml")
    fi

    if [ $# -gt 0 ]; then
        python3 -m pytest -vs "yt/wrapper/tests" -m opensource "${wrapper_report_args[@]}" "$@"
        return 0
    fi

    python3 -m pytest -vs "yt/local" "yt/yson" "yt/skiff" "${core_report_args[@]}"
    python3 -m pytest -vs "yt/wrapper/tests" -m opensource "${wrapper_report_args[@]}"
}

cmd_flow() {
    cmd_prepare

    # The Flow runner is self-contained (it assembles the flow-specific python,
    # protos and pipeline binaries on top of `prepare`, starts the local YT
    # recipe and runs pytest). Without arguments it runs the opensource CI
    # scope; pass --all or explicit targets to run more (see the runner).
    if [ $# -gt 0 ]; then
        "${SOURCE_ROOT}/yt/yt/flow/tests/run_tests.sh" "$@"
    else
        "${SOURCE_ROOT}/yt/yt/flow/tests/run_tests.sh" --ci
    fi
}

action="${1:-}"
[ -z "${action}" ] && { echo "Usage: $0 {unittests|prepare|integration|python|flow} [args]" >&2; exit 1; }
shift

case "${action}" in
    unittests)   cmd_unittests "$@";;
    prepare)     cmd_prepare "$@";;
    integration) cmd_integration "$@";;
    python)      cmd_python "$@";;
    flow)        cmd_flow "$@";;
    *) echo "Unknown action: ${action}" >&2; exit 1;;
esac
