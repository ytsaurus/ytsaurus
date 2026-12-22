ARG ROOT="/ytsaurus"
ARG VIRTUAL_ENV="${ROOT}/virtualenv"

ARG PYTHON_RUNTIME_VERSION="3.12"

ARG YT_CRON_ROOT="${ROOT}/cron"

FROM ubuntu:24.04

ARG ROOT
ENV ROOT=$ROOT

ARG PYTHON_RUNTIME_VERSION
ENV PYTHON_RUNTIME_VERSION=$PYTHON_RUNTIME_VERSION

ARG VIRTUAL_ENV
ENV VIRTUAL_ENV=$VIRTUAL_ENV

ARG YT_CRON_ROOT
ENV YT_CRON_ROOT=$YT_CRON_ROOT

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates "python${PYTHON_RUNTIME_VERSION}-venv" \
    && rm -rf /var/lib/apt/lists/* \
    && "python${PYTHON_RUNTIME_VERSION}" -m venv "${VIRTUAL_ENV}"

COPY requirements.txt /tmp/requirements.txt

ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY ./clear_tmp ${YT_CRON_ROOT}/clear_tmp
COPY ./prune_offline_cluster_nodes ${YT_CRON_ROOT}/prune_offline_cluster_nodes
COPY ./binaries ${YT_CRON_ROOT}/binaries

RUN SITE_PACKAGES="${VIRTUAL_ENV}/lib/python${PYTHON_RUNTIME_VERSION}/site-packages"; \
    ln -sd "${YT_CRON_ROOT}" "${SITE_PACKAGES}/yt/cron" \
    && for R in $(find ${YT_CRON_ROOT} -mindepth 2 -maxdepth 2 -type f -name requirements.txt); do \
      pip install --no-cache-dir -r ${R}; \
    done \
    && mkdir "${SITE_PACKAGES}/yt_cron" \
    && for L in $(find ${YT_CRON_ROOT} -mindepth 2 -maxdepth 2 -type d -name lib); do \
      NAME=$(basename $(dirname ${L})); \
      ln -sd ${L} ${SITE_PACKAGES}/yt_cron/${NAME}; \
    done

WORKDIR ${YT_CRON_ROOT}

COPY --from=docker entrypoint.sh /entrypoint.sh

RUN chmod +x /entrypoint.sh

ENTRYPOINT [ "/entrypoint.sh" ]
