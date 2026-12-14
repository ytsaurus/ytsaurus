FROM ubuntu:24.04
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /usr/bin
COPY bin/hydra_persistence_uploader hydra_persistence_uploader
COPY bin/timbertruck_os timbertruck_os
RUN chmod +x hydra_persistence_uploader
