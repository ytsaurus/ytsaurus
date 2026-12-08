#!/bin/bash -ex

script_name=$0

image_tag=""
ytsaurus_source_path="."
ytsaurus_build_path="."
yql_build_path="."
output_path="."
image_cr=""
component="ytsaurus"
apt_mirror="http://archive.ubuntu.com/"
install_nvidia_packages="false"
build_cache_repository=""
server_image_base="base-server"

print_usage() {
    cat << EOF
Usage: $script_name [-h|--help]
                    [--component some-component (default: '$component')]
                    [--ytsaurus-source-path /path/to/ytsaurus.repo (default: $ytsaurus_source_path)]
                    [--ytsaurus-build-path /path/to/ytsaurus.build (default: $ytsaurus_build_path)]
                    [--yql-build-path /path/to/yql.build (default: $yql_build_path)]
                    [--output-path /path/to/output (default: $output_path)]
                    [--image-tag some-tag (default: $image_tag)]
                    [--image-cr some-cr/ (default: '$image_cr')]
                    [--apt-mirror http://some.apt.mirror/ (default: '$apt_mirror')]
                    [--install-nvidia-packages true|false (default: '$install_nvidia_packages')]
                    [--build-cache-repository registry/image]
                    [--server-image-base base-server|base-server-crio (default: '$server_image_base')]
EOF
    exit 1
}

# Parse options
while [[ $# -gt 0 ]]; do
    key="$1"
    case $key in
        --component)
        component="$2"
        shift 2
        ;;
        --ytsaurus-source-path)
        ytsaurus_source_path="$2"
        shift 2
        ;;
        --ytsaurus-build-path)
        ytsaurus_build_path="$2"
        shift 2
        ;;
        --yql-build-path)
        yql_build_path="$2"
        shift 2
        ;;
        --output-path)
        output_path="$2"
        shift 2
        ;;
        --image-tag)
        image_tag="$2"
        shift 2
        ;;
        --image-cr)
        image_cr="$2"
        shift 2
        ;;
        --apt-mirror)
        apt_mirror="$2"
        shift 2
        ;;
        --install-nvidia-packages)
        install_nvidia_packages="$2"
        shift 2
        ;;
        --build-cache-repository)
        build_cache_repository="$2"
        shift 2
        ;;
        --server-image-base)
        server_image_base="$2"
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

rm -rf ${output_path}
mkdir -p ${output_path}

dockerfile="${ytsaurus_source_path}/yt/docker/ytsaurus/Dockerfile"
cp ${dockerfile} ${output_path}

mkdir -p ${output_path}/credits

if [[ "${component}" == "ytsaurus" ]]; then

    ytserver_all="${ytsaurus_build_path}/yt/yt/server/all/ytserver-all"
    gpuagent="${ytsaurus_source_path}/yt/yt/gpuagent/gpuagent"
    gpuagent_runner="${ytsaurus_source_path}/yt/docker/ytsaurus/gpuagent_runner.sh"
    init_queue_agent_state="${ytsaurus_build_path}/yt/python/yt/environment/bin/init_queue_agent_state/init_queue_agent_state"
    init_operations_archive="${ytsaurus_build_path}/yt/python/yt/environment/bin/init_operations_archive/init-operations-archive"
    credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/ytsaurus"

    cp ${ytserver_all} ${output_path}
    cp ${gpuagent} ${output_path}
    cp ${gpuagent_runner} ${output_path}
    cp ${init_queue_agent_state} ${output_path}
    cp ${init_operations_archive} ${output_path}

    cp -r ${ytsaurus_build_path}/ytsaurus_python ${output_path}

    cp -r ${credits}/*.CREDITS ${output_path}/credits

elif [[ "${component}" == "flow" || "${component}" == "flow-java" || "${component}" == "flow-python" ]]; then

    flow_server="${ytsaurus_build_path}/yt/yt/flow/bin/flow_server/flow_server"

    flow_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/flow"

    cp ${flow_server} ${output_path}

    cp -r ${flow_credits}/*.CREDITS ${output_path}/credits

    if [[ "${component}" == "flow-python" ]]; then
        # Sources of the Python SDK package: its own, the python packages it ships, the Flow
        # protos it compiles and the core protos those import. They keep their repo-relative
        # paths, since setup.py reads them by those paths.
        python_sdk_paths=(
            "yt/python/packages/ytsaurus-flow-companion"
            "yt/yt/flow/library/python/companion"
            "yt/yt/flow/library/python/runner"
            "yt/yt/flow/library/cpp/companion/proto"
            "yt/yt/flow/library/cpp/common/proto"
            "yt/yt_proto/yt/core/misc/proto"
            "yt/yt_proto/yt/core/ytree/proto"
            "yt/yt_proto/yt/core/yson/proto"
        )

        for python_sdk_path in "${python_sdk_paths[@]}"; do
            mkdir -p "${output_path}/python_sdk/$(dirname ${python_sdk_path})"
            cp -r "${ytsaurus_source_path}/${python_sdk_path}" "${output_path}/python_sdk/${python_sdk_path}"
        done
    fi

elif [[ "${component}" == "chyt" ]]; then

    ytserver_clickhouse="${ytsaurus_build_path}/yt/chyt/server/bin/ytserver-clickhouse"
    clickhouse_trampoline="${ytsaurus_build_path}/yt/chyt/trampoline/clickhouse-trampoline"

    chyt_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/chyt"
    setup_script="${ytsaurus_source_path}/yt/docker/ytsaurus/setup_cluster_for_chyt.sh"

    cp ${ytserver_clickhouse} ${output_path}
    cp ${clickhouse_trampoline} ${output_path}
    cp ${setup_script} ${output_path}

    cp -r ${chyt_credits}/*.CREDITS ${output_path}/credits

elif [[ "${component}" == "query-tracker" ]]; then

    ytserver_all="${ytsaurus_build_path}/yt/yt/server/all/ytserver-all"
    ytserver_yql_agent="${yql_build_path}/yt/yql/agent/bin/ytserver-yql-agent"
    qtworker="${yql_build_path}/yt/yql/tools/qtworker/qtworker"
    udf_resolver="${yql_build_path}/yql/essentials/tools/udf_resolver/udf_resolver"
    udf_dep_stub="${yql_build_path}/yql/essentials/tools/udf_dep_stub/libyql_udf_dep_stub.so"
    udf_admin="${yql_build_path}/yt/yql/tools/udf_admin/udf_admin"
    init_query_tracker_state="${ytsaurus_build_path}/yt/python/yt/environment/bin/init_query_tracker_state/init_query_tracker_state"
    mrjob="${yql_build_path}/yt/yql/tools/mrjob/mrjob"
    dq_vanilla_job="${yql_build_path}/yt/yql/dq_vanilla_job/dq_vanilla_job"
    dq_vanilla_job_lite="${yql_build_path}/yt/yql/dq_vanilla_job.lite/dq_vanilla_job.lite"

    ytsaurus_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/ytsaurus"
    qt_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/query-tracker"

    cp ${ytserver_all} ${output_path}
    cp ${ytserver_yql_agent} ${output_path}
    cp ${qtworker} ${output_path}
    cp ${udf_resolver} ${output_path}
    cp ${udf_dep_stub} ${output_path}
    cp ${udf_admin} ${output_path}
    cp ${mrjob} ${output_path}
    cp ${dq_vanilla_job} ${output_path}
    cp ${dq_vanilla_job_lite} ${output_path}
    cp ${init_query_tracker_state} ${output_path}

    cp -r ${yql_build_path}/yql_shared_libraries/yql ${output_path}/yql

    cp -r ${ytsaurus_build_path}/ytsaurus_python ${output_path}

    cp -r ${ytsaurus_credits}/ytserver-all.CREDITS ${output_path}/credits
    cp -r ${ytsaurus_credits}/init_query_tracker_state.CREDITS ${output_path}/credits
    cp -r ${qt_credits}/*.CREDITS ${output_path}/credits

elif [[ "${component}" == "strawberry" ]]; then

    strawberry_controller="${ytsaurus_source_path}/yt/chyt/controller/cmd/chyt-controller/chyt-controller"
    credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/strawberry"

    cp ${strawberry_controller} ${output_path}

    cp -r ${credits}/chyt-controller.CREDITS ${output_path}/credits

elif [[ "${component}" == "local" ]]; then

    ytserver_all="${ytsaurus_build_path}/yt/yt/server/all/ytserver-all"
    ytserver_all_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/ytsaurus"

    ytserver_yql_agent="${yql_build_path}/yt/yql/agent/bin/ytserver-yql-agent"
    init_query_tracker_state="${ytsaurus_build_path}/yt/python/yt/environment/bin/init_query_tracker_state/init_query_tracker_state"
    mrjob="${yql_build_path}/yt/yql/tools/mrjob/mrjob"
    dq_vanilla_job="${yql_build_path}/yt/yql/dq_vanilla_job/dq_vanilla_job"
    dq_vanilla_job_lite="${yql_build_path}/yt/yql/dq_vanilla_job.lite/dq_vanilla_job.lite"

    ytsaurus_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/ytsaurus"
    qt_credits="${ytsaurus_source_path}/yt/docker/ytsaurus/credits/query-tracker"
    configure_file="${ytsaurus_source_path}/yt/docker/local/configure.sh"
    start_file="${ytsaurus_source_path}/yt/docker/local/start.sh"

    cp ${ytserver_all} ${output_path}
    cp -r ${ytsaurus_build_path}/ytsaurus_python ${output_path}

    # YQL/QT files.
    cp ${ytserver_yql_agent} ${output_path}
    cp ${mrjob} ${output_path}
    cp ${dq_vanilla_job} ${output_path}
    cp ${dq_vanilla_job_lite} ${output_path}
    cp ${init_query_tracker_state} ${output_path}
    cp -r ${yql_build_path}/yql_shared_libraries/yql ${output_path}/yql

    # YT local specific files.
    cp ${configure_file} ${output_path}
    cp ${start_file} ${output_path}

    # Credits.
    mkdir -p ${output_path}/credits
    cp -r ${ytserver_all_credits}/*.CREDITS ${output_path}/credits
    cp -r ${qt_credits}/*.CREDITS ${output_path}/credits

elif [[ "${component}" == "job-environment" ]]; then

    echo "Do nothing" > /dev/null

else
    echo "Unknown component: ${component}"
fi

cd ${output_path}

common_docker_build_args=(
    --build-arg "APT_MIRROR=${apt_mirror}"
    --build-arg "INSTALL_NVIDIA_PACKAGES=${install_nvidia_packages}"
    --build-arg "SERVER_IMAGE_BASE=${server_image_base}"
)

if [[ "${component}" == "flow-python" ]]; then
    # The SDK is published at the release version, which is what the image tag carries: strip
    # the test-release prefix and the build-type suffix off it.
    package_version="${image_tag#dev-}"
    package_version="${package_version%-relwithdebinfo}"

    common_docker_build_args+=(
        --build-arg "FLOW_PYTHON_PACKAGE_VERSION=${package_version}"
    )
fi

if [[ -n "${build_cache_repository}" ]]; then
    cache_from_args=(
        --cache-from "type=registry,ref=${build_cache_repository}:ya-make-main"
    )
    for cache_family in stable query-tracker chyt; do
        for cache_slot in 0 1 2; do
            cache_from_args+=(
                --cache-from "type=registry,ref=${build_cache_repository}:ya-make-${cache_family}-${cache_slot}"
            )
        done
    done

    docker buildx build \
        --load \
        --target "${component}" \
        "${cache_from_args[@]}" \
        "${common_docker_build_args[@]}" \
        -t "${image_cr}ytsaurus/${component}:${image_tag}" .
else
    docker build \
        --target "${component}" \
        "${common_docker_build_args[@]}" \
        -t "${image_cr}ytsaurus/${component}:${image_tag}" .
fi
