# Arguments used in FROM statements need to be declared before the first FROM statement.

ARG UBUNTU_CODENAME=noble
ARG UBUNTU_IMAGE=ubuntu:${UBUNTU_CODENAME}
ARG APT_MIRROR="http://archive.ubuntu.com/"

# Args for ytsaurus-server-override.
ARG BASE_REPOSITORY="ghcr.io/ytsaurus/ytsaurus-nightly"
ARG BASE_IMAGE="latest"

# Args for base-server-crio
ARG K8S_VERSION="v1.36"
ARG CRIO_VERSION="v1.36"

# Args for odin.
ARG PYTHON_RUNTIME_VERSION="3.11"

ARG ODIN_ROOT="/ytsaurus"
ARG ODIN_VIRTUAL_ENV="${ODIN_ROOT}/virtualenv"
ARG ODIN_RUNTIME_ROOT="/var/odin"
ARG ODIN_CHECKS_DIR="${ODIN_RUNTIME_ROOT}/checks"
ARG ODIN_CHECKS_DATA_DIR="${ODIN_RUNTIME_ROOT}/checks-data"

# Flow control args.
# copy-ytsaurus-python-binaries or build-ytsaurus-python-binaries
ARG PYTHON_BUILD_BASE="copy-ytsaurus-python-binaries"
# base-server or base-server-crio
ARG SERVER_IMAGE_BASE="base-server"

##########################################################################################

FROM ${UBUNTU_IMAGE} AS ubuntu-base

ARG UBUNTU_CODENAME
ARG APT_MIRROR

# https://launchpad.net/~deadsnakes/+archive/ubuntu/ppa
ADD --chmod=664 \
  https://keyserver.ubuntu.com/pks/lookup?op=get&search=0xF23C5A6CF475977595C89F51BA6932366A755776 \
  /etc/apt/keyrings/deadsnakes-ubuntu-ppa.asc

RUN <<-EOT
#!/bin/bash
set -eux -o pipefail

sed -i "s|http://archive.ubuntu.com/|${APT_MIRROR}|g" /etc/apt/sources.list

# https://launchpad.net/~deadsnakes/+archive/ubuntu/ppa
cat <<EOF >/etc/apt/sources.list.d/deadsnakes-ubuntu-ppa-${UBUNTU_CODENAME}.list
deb [signed-by=/etc/apt/keyrings/deadsnakes-ubuntu-ppa.asc] http://ppa.launchpadcontent.net/deadsnakes/ppa/ubuntu ${UBUNTU_CODENAME} main
# deb-src [signed-by=/etc/apt/keyrings/deadsnakes-ubuntu-ppa.asc] http://ppa.launchpadcontent.net/deadsnakes/ppa/ubuntu ${UBUNTU_CODENAME} main
EOF

EOT

##########################################################################################

FROM golang:1.22.12 AS pprof-builder
ENV CGO_ENABLED=0
ENV GOBIN=/
RUN go install github.com/google/pprof@v0.0.0-20200417002340-c6e0a841f49a

##########################################################################################

FROM ubuntu-base AS base

ARG NVIDIA_CONTAINER_TOOLKIT_VERSION="1.17.8-1"
ARG INSTALL_NVIDIA_PACKAGES="false"

USER root

WORKDIR /tmp

RUN <<-EOT
#!/bin/bash
set -eux -o pipefail

export DEBIAN_FRONTEND=noninteractive
export TZ=Etc/UTC

apt-get update -q --error-on=any

packages=(
  curl
  dnsutils
  gdb
  iproute2
  iputils-ping
  less
  libidn11-dev
  lsb-release
  lsof
  python3-pip
  python3.8
  python3.8-distutils
  python3.11
  python3.11-venv
  strace
  telnet
  tini
  unzip
  zstd
  google-perftools
  # linux-tools-generic
  linux-tools-generic-hwe-24.04
  procps
  jq
  htop
  vim
  ncdu
  iperf
  netcat-openbsd
  tcpdump
  wget
  llvm
  git
)

apt-get install -y "${packages[@]}"

ln -s /usr/lib/linux-tools/*/perf /usr/local/bin/

apt-get clean
rm -rf /var/lib/apt/lists/*

EOT

# https://nvidia.github.io/libnvidia-container/stable/
# https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html
# NOTE: key is expired 2021-06-16 but still in use, they publish repo like from 2018.
ADD --checksum=sha256:c880576d6cf75a48e5027a871bac70fd0421ab07d2b55f30877b21f1c87959c9 \
  --chmod=664 \
  https://nvidia.github.io/libnvidia-container/gpgkey \
  /etc/apt/keyrings/nvidia-container-toolkit-keyring.asc

RUN <<-EOT
#!/bin/bash
set -eux -o pipefail

[ "$INSTALL_NVIDIA_PACKAGES" = "true" ] || exit 0

tee <<EOF >/etc/apt/sources.list.d/nvidia-container-toolkit.list
deb [signed-by=/etc/apt/keyrings/nvidia-container-toolkit-keyring.asc] https://nvidia.github.io/libnvidia-container/stable/deb/\$(ARCH) /
# deb [signed-by=/etc/apt/keyrings/nvidia-container-toolkit-keyring.asc] #https://nvidia.github.io/libnvidia-container/experimental/deb/\$(ARCH) /
EOF

nvidia_packages=(
  nvidia-container-toolkit=${NVIDIA_CONTAINER_TOOLKIT_VERSION}
  nvidia-container-toolkit-base=${NVIDIA_CONTAINER_TOOLKIT_VERSION}
  libnvidia-container-tools=${NVIDIA_CONTAINER_TOOLKIT_VERSION}
  libnvidia-container1=${NVIDIA_CONTAINER_TOOLKIT_VERSION}
)

export DEBIAN_FRONTEND=noninteractive
apt -o Acquire::Retries=5 -o Acquire::https::Timeout=30 update -q --error-on=any

apt policy nvidia-container-toolkit

apt -o Acquire::Retries=5 -o Acquire::https::Timeout=30 install -y "${nvidia_packages[@]}"

apt-get clean
rm -rf /var/lib/apt/lists/*

EOT

COPY --from=pprof-builder /pprof /usr/local/bin/pprof

##########################################################################################

FROM base AS job-environment

# Libpython shared objects that are needed for YQL system python UDFs to work.
RUN apt-get update && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y \
  libpython3.8 \
  libpython3.9 \
  libpython3.10 \
  libpython3.11

RUN apt-get update && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y \
  openjdk-11-jdk \
  openjdk-17-jdk \
  openjdk-21-jdk \
  openjdk-25-jdk \
  java-common

RUN HOST_ARCH=$(dpkg --print-architecture) \
  && ln -s /usr/lib/jvm/java-11-openjdk-${HOST_ARCH} /opt/jdk11 \
  && ln -s /usr/lib/jvm/java-17-openjdk-${HOST_ARCH} /opt/jdk17 \
  && ln -s /usr/lib/jvm/java-21-openjdk-${HOST_ARCH} /opt/jdk21 \
  && ln -s /usr/lib/jvm/java-25-openjdk-${HOST_ARCH} /opt/jdk25 \
  && update-java-alternatives --set java-1.11.0-openjdk-${HOST_ARCH}

##########################################################################################

FROM base AS build-ytsaurus-python-binaries

ARG PROTOC_VERSION="3.20.1"

RUN PROTOC_ARCH=$(uname -m | sed -e 's/aarch64/aarch_64/') \
    && curl -sL -o protoc.zip https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-${PROTOC_ARCH}.zip \
    && unzip protoc.zip -d /usr/local \
    && rm protoc.zip

ARG SOURCE_ROOT=/ytsaurus

RUN mkdir -p ${SOURCE_ROOT}
COPY ./yt/python ${SOURCE_ROOT}/yt/python
COPY ./yt/yt/python ${SOURCE_ROOT}/yt/yt/python
COPY ./yt/yt/tools/record_codegen ${SOURCE_ROOT}/yt/yt/tools/record_codegen
COPY ./certs/cacert.pem ${SOURCE_ROOT}/certs/cacert.pem

ARG BUILD_ROOT=/tmp

RUN mkdir -p ${BUILD_ROOT}
COPY ./artifacts/libyson_lib.so ${BUILD_ROOT}/yt/yt/python/yson_shared/libyson_lib.so
COPY ./artifacts/libdriver_lib.so ${BUILD_ROOT}/yt/yt/python/driver/native_shared/libdriver_lib.so
COPY ./artifacts/libdriver_rpc_lib.so ${BUILD_ROOT}/yt/yt/python/driver/rpc_shared/libdriver_rpc_lib.so

RUN python3.11 -m venv package-env
RUN . package-env/bin/activate; \
    ${SOURCE_ROOT}/yt/python/packages/build_ytsaurus_packages.sh --ytsaurus-source-path ${SOURCE_ROOT} --ytsaurus-build-path ${BUILD_ROOT} --apply-auditwheel

##########################################################################################

FROM base AS copy-ytsaurus-python-binaries

COPY ./ytsaurus_python /tmp/ytsaurus_python

##########################################################################################

FROM ${PYTHON_BUILD_BASE} AS base-ytsaurus-python-packages

RUN for package in client yson local native_driver; \
  do \
    dist_dir="/tmp/ytsaurus_python/ytsaurus_${package}_dist"; \
    wheel_path="${dist_dir}/$(ls ${dist_dir} | grep "^ytsaurus_$package.*whl$")"; \
    python3.8 -m pip install ${wheel_path}; \
  done

RUN python3.8 -m pip install packaging==24.1

RUN ln -s /usr/local/bin/yt /usr/bin/yt -f

RUN rm -rf /tmp/ytsaurus_python

# TODO(YTADMIN-12627)
# python3-cryptography breaks ytsaurus-client in the image: https://github.com/pyca/cryptography/issues/9060#issuecomment-1983130684.
RUN DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get remove -y --auto-remove \
  python3-cryptography 2>/dev/null || true

##########################################################################################

FROM base-ytsaurus-python-packages AS base-server

RUN apt-get update && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y \
  containerd \
  openjdk-11-jdk \
  openjdk-17-jdk \
  openjdk-21-jdk \
  openjdk-25-jdk \
  java-common

RUN HOST_ARCH=$(dpkg --print-architecture) \
  && ln -s /usr/lib/jvm/java-11-openjdk-${HOST_ARCH} /opt/jdk11 \
  && ln -s /usr/lib/jvm/java-17-openjdk-${HOST_ARCH} /opt/jdk17 \
  && ln -s /usr/lib/jvm/java-21-openjdk-${HOST_ARCH} /opt/jdk21 \
  && ln -s /usr/lib/jvm/java-25-openjdk-${HOST_ARCH} /opt/jdk25 \
  && update-java-alternatives --set java-1.11.0-openjdk-${HOST_ARCH}

# Default python to be used by python3 jobs, for compatibility with jupyter tutorial.
RUN ln -s /usr/bin/python3.8 /usr/bin/python3 -f
# Force lsb_release to use python it was born to use.
RUN sed -i 's/python3/python3.8/' /usr/bin/lsb_release

##########################################################################################

FROM base-server AS base-server-crio

ARG K8S_VERSION
ARG CRIO_VERSION

ADD --chmod=644 https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/Release.key \
            /etc/apt/keyrings/kubernetes-apt-keyring.asc

ADD --chmod=644 https://downloadcontent.opensuse.org/repositories/isv:/cri-o:/stable:/${CRIO_VERSION}/deb/Release.key \
            /etc/apt/keyrings/cri-o-apt-keyring.asc

# Install CRI-O, see https://cri-o.io/
RUN <<-EOT
#!/bin/bash
set -eux -o pipefail

cat <<EOF >/etc/apt/sources.list.d/kubernetes.list
deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.asc] https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/ /
EOF

cat <<EOF >/etc/apt/sources.list.d/cri-o.list
deb [signed-by=/etc/apt/keyrings/cri-o-apt-keyring.asc] https://downloadcontent.opensuse.org/repositories/isv:/cri-o:/stable:/${CRIO_VERSION}/deb/ /
EOF

export DEBIAN_FRONTEND=noninteractive
apt-get -o Acquire::Retries=5 -o Acquire::https::Timeout=30 update -q --error-on=any
apt-get -o Acquire::Retries=5 -o Acquire::https::Timeout=30 install -y --no-install-recommends cri-tools cri-o
EOT

##########################################################################################

FROM ${SERVER_IMAGE_BASE} AS ytsaurus-bloated

# YTsaurus binary.
COPY ./ytserver-all /usr/bin/ytserver-all
RUN ln -s /usr/bin/ytserver-all /usr/bin/ytserver-master && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-master-cache && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-clock && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-discovery && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-node && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-offshore-data-gateway && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-job-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-exec && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-http-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-kafka-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-cypress-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-tools && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-scheduler && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-controller-agent && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-queue-agent && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-tcp-proxy && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-tablet-balancer && \
    ln -s /usr/bin/ytserver-all /usr/bin/ytserver-bundle-controller && \
    true

# GPU agent.
COPY ./gpuagent /usr/bin/gpuagent

# YTsaurus credits files.
COPY ./credits/*.CREDITS /usr/bin/

# Scripts for init jobs.
COPY ./init_queue_agent_state /usr/bin/init_queue_agent_state
COPY ./init-operations-archive /usr/bin/init_operations_archive
RUN ln -s /usr/bin/init_operations_archive /usr/bin/init_operation_archive

# GpuAgent runner script.
COPY ./gpuagent_runner.sh /usr/bin/gpuagent_runner.sh


FROM scratch AS ytsaurus
COPY --from=ytsaurus-bloated / /

##########################################################################################

FROM base AS chyt

# CHYT binaries.
COPY ./clickhouse-trampoline /usr/bin/clickhouse-trampoline
COPY ./ytserver-clickhouse /usr/bin/ytserver-clickhouse

# CHYT credits files.
COPY ./credits/ytserver-clickhouse.CREDITS /usr/bin/ytserver-clickhouse.CREDITS
COPY ./credits/clickhouse-trampoline.CREDITS /usr/bin/clickhouse-trampoline.CREDITS

# Install YT client for setup script.
RUN python3.8 -m pip install ytsaurus-client
RUN ln -s /usr/local/bin/yt /usr/bin/yt -f

# TODO(YTADMIN-12627)
# python3-cryptography breaks ytsaurus-client in the image: https://github.com/pyca/cryptography/issues/9060#issuecomment-1983130684.
RUN DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get remove -y --auto-remove \
  python3-cryptography 2>/dev/null || true

# Setup script.
COPY ./setup_cluster_for_chyt.sh /setup_cluster_for_chyt.sh
RUN chmod 755 /setup_cluster_for_chyt.sh

##########################################################################################

FROM base AS flow

# Flow binary. A single binary serves as controller, worker and runner; the role
# is chosen at startup by YT_FLOW_MODE.
COPY ./flow_server /usr/bin/flow_server
# The Java, Python and Go SDK launchers hand the pipeline to the flow_server named here.
ENV YT_FLOW_BIN=/usr/bin/flow_server

# Flow credits files.
COPY ./credits/flow_server.CREDITS /usr/bin/flow_server.CREDITS

# Where a user mounts the pipeline dir to launch it: relative spec and program paths resolve here.
WORKDIR /app/pipeline

ENTRYPOINT ["/usr/bin/flow_server"]

##########################################################################################

FROM flow AS flow-java

# Flow server with a Java runtime, for pipelines whose computations run in the Java SDK:
# the worker starts the companion inside its own job, so the JRE has to sit next to
# flow_server. The path matches the eclipse-temurin images, so jdk_bin_path stays
# /opt/java/openjdk/bin/java.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"

ENTRYPOINT ["/opt/java/openjdk/bin/java"]

##########################################################################################

FROM flow AS flow-python

# Flow server with the Python SDK, for pipelines whose computations run in Python:
# the worker starts the companion inside its own job, so the interpreter and the SDK have to
# sit next to flow_server. The SDK is built from the same sources as flow_server, so the two
# speak the same companion_service.proto by construction.
ARG FLOW_PYTHON_PACKAGE_VERSION

# The sources the package build reads; build.sh lays them out under their repo-relative paths.
COPY ./python_sdk /tmp/python_sdk

RUN set -eux; \
    YTSAURUS_PACKAGE_VERSION="${FLOW_PYTHON_PACKAGE_VERSION}" python3 -m pip install \
        --break-system-packages --no-cache-dir /tmp/python_sdk/yt/python/packages/ytsaurus-flow-companion; \
    rm -rf /tmp/python_sdk; \
    python3 -c 'from yt.yt.flow.library.python.companion import Pipeline, server'

ENTRYPOINT ["/usr/bin/python3"]

##########################################################################################

FROM base-ytsaurus-python-packages AS base-query-tracker

# Libpython shared objects that are needed for YQL system python UDFs to work.
# TODO(aleksandr.gaev) use stubs instead. We don't need working libpythons here.
RUN apt-get update && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y \
  libpython3.8 \
  libpython3.9 \
  libpython3.10 \
  libpython3.11

##########################################################################################

FROM base-query-tracker AS query-tracker-bloated

# Query tracker binaries.
COPY ./ytserver-all /usr/bin/ytserver-all
RUN ln -s /usr/bin/ytserver-all /usr/bin/ytserver-query-tracker

COPY ./ytserver-yql-agent /usr/bin/ytserver-yql-agent
COPY ./qtworker /usr/bin/qtworker
COPY ./udf_resolver /usr/bin/udf_resolver
COPY ./libyql_udf_dep_stub.so /usr/lib/libyql_udf_dep_stub.so
COPY ./mrjob /usr/bin/mrjob
COPY ./dq_vanilla_job /usr/bin/dq_vanilla_job
COPY ./dq_vanilla_job.lite /usr/bin/dq_vanilla_job.lite
COPY ./yql /usr/lib/yql

RUN ln -s /usr/lib/yql/liblibidn-dynamic.so /usr/bin/liblibidn-dynamic.so
RUN ln -s /usr/lib/yql/libiconv.so /usr/bin/libiconv.so
RUN ln -s /usr/lib/yql/liblibaio-dynamic.so /usr/bin/liblibaio-dynamic.so

# Scripts for init jobs.
COPY ./init_query_tracker_state /usr/bin/init_query_tracker_state

# Query tracker credits files.
COPY ./credits/ytserver-all.CREDITS /usr/bin/ytserver-all.CREDITS
COPY ./credits/init_query_tracker_state.CREDITS /usr/bin/init_query_tracker_state.CREDITS

FROM scratch AS query-tracker
COPY --from=query-tracker-bloated / /

##########################################################################################

FROM base AS strawberry

# Strawberry binary.
COPY ./chyt-controller /usr/bin/strawberry-controller
RUN ln -s /usr/bin/strawberry-controller /usr/bin/chyt-controller

# Strawberry credits files.
COPY ./credits/chyt-controller.CREDITS /usr/bin/strawberry-controller.CREDITS

##########################################################################################

FROM ${SERVER_IMAGE_BASE} AS local-bloated

COPY ./ytserver-all /usr/bin/ytserver-all
COPY ./ytserver-yql-agent /usr/bin/ytserver-yql-agent
COPY ./credits/*.CREDITS /usr/bin
COPY ./mrjob /usr/bin/mrjob
COPY ./dq_vanilla_job /usr/bin/dq_vanilla_job
COPY ./dq_vanilla_job.lite /usr/bin/dq_vanilla_job.lite
COPY ./yql/* /usr/bin

# Libpython shared objects that are needed for YQL system python UDFs to work.
# TODO(aleksandr.gaev) use stubs instead. We don't need working libpythons here.
RUN apt-get update && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y \
  libpython3.8 \
  libpython3.9 \
  libpython3.10 \
  libpython3.11

FROM scratch AS local
COPY --from=local-bloated / /

WORKDIR /tmp

COPY ./configure.sh .
RUN ./configure.sh /var/lib/yt/local-cypress
RUN rm /tmp/configure.sh

COPY ./start.sh /usr/bin/start.sh

VOLUME /var/lib/yt/local-cypress
EXPOSE 80

ENTRYPOINT ["bash", "/usr/bin/start.sh"]

##########################################################################################

FROM ${BASE_REPOSITORY}:${BASE_IMAGE} AS ytsaurus-server-override-bloated

USER root

# Override binaries built from source.
COPY ./ytserver-all /usr/bin/ytserver-all
COPY ./init_queue_agent_state /usr/bin/init_queue_agent_state
COPY ./init-operations-archive /usr/bin/init_operations_archive

FROM scratch AS ytsaurus-server-override
COPY --from=ytsaurus-server-override-bloated / /

##########################################################################################

FROM base AS odin-installer

ARG ODIN_ROOT
ARG ODIN_VIRTUAL_ENV
ARG ODIN_CHECKS_DIR
ARG ODIN_CHECKS_DATA_DIR

ARG SOURCE_ROOT="${ODIN_ROOT}/ytsaurus"
ARG ODIN_SOURCE_ROOT="${SOURCE_ROOT}/yt/odin"
ARG BUILD_ROOT="${ODIN_ROOT}/build"
ARG PYTHON_ROOT="${ODIN_ROOT}/python"

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      build-essential \
      libcap-dev \
    && rm -rf /var/lib/apt/lists/*

COPY --link ./ ${SOURCE_ROOT}/

WORKDIR ${ODIN_ROOT}

RUN pip install virtualenv --break-system-packages \
    && virtualenv ${ODIN_VIRTUAL_ENV}

RUN . ${ODIN_VIRTUAL_ENV}/bin/activate \
    && mkdir ${PYTHON_ROOT} \
    && cd ${SOURCE_ROOT} && pip install -e yt/python/packages \
    && cd ${PYTHON_ROOT} \
    && python ${ODIN_SOURCE_ROOT}/packages/prepare_python_modules.py --source-root "$SOURCE_ROOT" --output-path "$PYTHON_ROOT" \
    && cp "${ODIN_SOURCE_ROOT}/packages/setup.py" ./ && python setup.py bdist_wheel --universal

RUN . ${ODIN_VIRTUAL_ENV}/bin/activate \
    && pip install -r ${ODIN_SOURCE_ROOT}/requirements.txt \
    && pip install ytsaurus-client ytsaurus-yson ytsaurus-rpc-driver \
    && pip install $PYTHON_ROOT/dist/*

RUN mkdir -p ${ODIN_CHECKS_DIR} \
    && mkdir -p ${ODIN_CHECKS_DATA_DIR} \
    && for CHECK in $(find ${ODIN_SOURCE_ROOT}/checks/bin -mindepth 1 -maxdepth 1 -type d); do \
      CHECK=$(basename ${CHECK}); \
      mkdir -p ${ODIN_CHECKS_DIR}/${CHECK}; \
      ln -sf ${ODIN_VIRTUAL_ENV}/bin/${CHECK} ${ODIN_CHECKS_DIR}/${CHECK}/${CHECK}; \
    done

##########################################################################################

FROM base AS odin

ARG ODIN_VIRTUAL_ENV
ENV ODIN_VIRTUAL_ENV $ODIN_VIRTUAL_ENV

ARG ODIN_RUNTIME_ROOT
ENV ODIN_RUNTIME_ROOT $ODIN_RUNTIME_ROOT

COPY --from=odin-installer ${ODIN_VIRTUAL_ENV}/ ${ODIN_VIRTUAL_ENV}/
COPY --from=odin-installer ${ODIN_RUNTIME_ROOT}/ ${ODIN_RUNTIME_ROOT}/

RUN mkdir -p ${ODIN_RUNTIME_ROOT}/log \
    && ln -sf /dev/stdout ${ODIN_RUNTIME_ROOT}/log/odin.log \
    && ln -sf /dev/stdout ${ODIN_RUNTIME_ROOT}/log/webservice.log

ENV PATH "${ODIN_VIRTUAL_ENV}/bin:${PATH}"
# This is important for some checks to work correctly and find odin modules.
ENV VIRTUAL_ENV ${ODIN_VIRTUAL_ENV}

WORKDIR ${ODIN_RUNTIME_ROOT}

##########################################################################################
