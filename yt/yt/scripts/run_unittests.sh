#!/bin/bash -ex
# Should be run inside build directory

function retry {
    local retries=3
    local count=0
    until "$@"; do
        exit_code=$?
        count=$(($count + 1))
        if [ $count -lt $retries ]; then
            echo "Attempt $count failed with exit code $exit_code. Retrying..."
        else
            echo "Attempt $count failed with exit code $exit_code. No more retries."
            return $exit_code
        fi
    done
    return 0
}

function run_gtest {
    local report="$1"
    shift
    local filter=()
    if [[ ${YT_CMAKE_BLACKHOLE_NETNS:-} == 1 && ${1##*/} == unittester-core-bus ]]; then
        local blackhole_tests=TBusTest.BlackHole:TSslTest.BlackHole
        # A TCP socket filter requires CAP_NET_ADMIN in the user namespace that owns the socket's network namespace.
        unshare --user --map-root-user --net sh -ec 'ip link set lo up; exec "$@"' sh \
            "$@" --gtest_filter="${blackhole_tests}" --gtest_output="xml:${report%.xml}-blackhole.xml" || return $?
        filter=(--gtest_filter="-${blackhole_tests}")
    fi
    "$@" "${filter[@]}" --gtest_output="xml:${report}"
}

# unittester-containers requires porto to be installed.
for unittester_binary in $(find . -name "unittester-*" -type f); do
    if [[ ${unittester_binary} =~ "unittester-containers" ]]; then
        continue
    fi
    echo "Running ${unittester_binary}"
    unittester_name="$(basename ${unittester_binary})"
    retry run_gtest "junit-${unittester_name}.xml" "${unittester_binary}"
done

for unittester_binary in $(find . -name "*-ut" -type f); do
    if [[ ${unittester_binary} =~ "library-cpp-logger-global" ]]; then
        continue
    elif [[ ${unittester_binary} =~ "yt-cpp-mapreduce" ]]; then
        continue
    fi
    echo "Running ${unittester_binary}"
    retry ${unittester_binary}
done
