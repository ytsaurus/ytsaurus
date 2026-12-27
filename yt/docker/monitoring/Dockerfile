ARG VIRTUAL_ENV="/ytsaurus/virtualenv"

FROM ubuntu:24.04

ARG VIRTUAL_ENV
ENV VIRTUAL_ENV=$VIRTUAL_ENV

ENV YT_MONITORING_ROOT=/ytsaurus/monitoring

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl jq python3.12-venv && \
    rm -rf /var/lib/apt/lists/* && \
    python3.12 -m venv "${VIRTUAL_ENV}"

ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"

WORKDIR ${YT_MONITORING_ROOT}

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --from=generated grafana ./generated/grafana
COPY --chmod=755 ./scripts ./scripts

CMD ["/bin/bash"]
