ARG BASE_IMAGE

FROM ${BASE_IMAGE} AS kafka

# The Kafka image is based on UBI Micro and has no package manager.
FROM registry.access.redhat.com/ubi9/ubi-minimal:latest AS installer

COPY --from=kafka / /mnt/rootfs/
RUN microdnf install \
        --installroot /mnt/rootfs \
        --noplugins \
        --config /etc/dnf/dnf.conf \
        --setopt=cachedir=/var/cache/microdnf \
        --setopt=reposdir=/etc/yum.repos.d \
        --setopt=varsdir=/etc/dnf \
        --setopt=install_weak_deps=0 \
        --setopt=tsflags=nodocs \
        --releasever 9 \
        -y tar gzip \
    && microdnf \
        --installroot /mnt/rootfs \
        --noplugins \
        --config /etc/dnf/dnf.conf \
        --setopt=cachedir=/var/cache/microdnf \
        --setopt=reposdir=/etc/yum.repos.d \
        --setopt=varsdir=/etc/dnf \
        clean all

FROM kafka

COPY --from=installer /mnt/rootfs/ /

ARG AIVEN_PLUGIN_VERSION="1.2.0"
ARG TIERED_STORAGE_URL="https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download"

USER root:root
RUN mkdir -p /opt/kafka/plugins/tiered-storage

RUN curl -sL "$TIERED_STORAGE_URL/v$AIVEN_PLUGIN_VERSION/s3-$AIVEN_PLUGIN_VERSION.tgz" | tar -xz  --strip-components=1 -C "/opt/kafka/plugins/tiered-storage"
RUN curl -sL "$TIERED_STORAGE_URL/v$AIVEN_PLUGIN_VERSION/core-$AIVEN_PLUGIN_VERSION.tgz" | tar -xz  --strip-components=1 -C "/opt/kafka/plugins/tiered-storage"
RUN curl -sL "$TIERED_STORAGE_URL/v$AIVEN_PLUGIN_VERSION/filesystem-$AIVEN_PLUGIN_VERSION.tgz" | tar -xz  --strip-components=1 -C "/opt/kafka/plugins/tiered-storage"

RUN rm -rf /tmp/tiered-storage

USER 1001
