ARG BASE_IMAGE

FROM registry.access.redhat.com/ubi9/ubi-minimal:latest AS downloader

ARG AIVEN_PLUGIN_VERSION="1.2.0"
ARG TIERED_STORAGE_URL="https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download"

RUN microdnf --setopt=install_weak_deps=0 --setopt=tsflags=nodocs install -y tar gzip

RUN set -e; \
    mkdir -p /tmp/tiered-storage; \
    for plugin in s3 core filesystem; do \
        curl -fsSL "$TIERED_STORAGE_URL/v$AIVEN_PLUGIN_VERSION/$plugin-$AIVEN_PLUGIN_VERSION.tgz" -o /tmp/plugin.tgz; \
        tar -xzf /tmp/plugin.tgz --strip-components=1 -C /tmp/tiered-storage; \
    done; \
    rm /tmp/plugin.tgz

FROM ${BASE_IMAGE}

COPY --from=downloader /tmp/tiered-storage/ /opt/kafka/plugins/tiered-storage/

USER 1001
