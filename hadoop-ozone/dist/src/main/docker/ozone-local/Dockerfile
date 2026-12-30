# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Headless single-port Apache Ozone local container image (`ozone local` + `ozone fs`).
#
# Build from the repository root after `mvn -Pdist -DskipTests -DskipShade -DskipRecon package`:
#   docker build -f hadoop-ozone/dist/src/main/docker/ozone-local/Dockerfile \
#     --build-arg OZONE_DIST_DIR=hadoop-ozone/dist/target/ozone-2.4.0-SNAPSHOT \
#     -t apache/ozone-local:dev .

FROM eclipse-temurin:21-jdk-jammy AS builder

ARG TARGETARCH
ARG OZONE_DIST_DIR=hadoop-ozone/dist/target/ozone-2.4.0-SNAPSHOT

COPY hadoop-ozone/dist/dev-support/bin/local-dist-layout-stitching /usr/local/bin/local-dist-layout-stitching
COPY ${OZONE_DIST_DIR} /build/ozone-dist

RUN chmod +x /usr/local/bin/local-dist-layout-stitching \
    && case "${TARGETARCH:-amd64}" in \
         amd64) ROCKSDB_ARCH="linux64" ;; \
         arm64) ROCKSDB_ARCH="linux-aarch64" ;; \
         *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
       esac \
    && /usr/local/bin/local-dist-layout-stitching \
         --source /build/ozone-dist \
         --output /opt/ozone \
         --exclude-recon \
         --trim-rocksdb-arch "${ROCKSDB_ARCH}" \
    && jlink \
         --add-modules java.base,java.compiler,java.desktop,java.instrument,java.logging,java.management,java.naming,java.net.http,java.prefs,java.rmi,java.scripting,java.security.jgss,java.security.sasl,java.sql,java.xml,jdk.charsets,jdk.crypto.cryptoki,jdk.crypto.ec,jdk.management,jdk.management.agent,jdk.naming.dns,jdk.security.auth,jdk.security.jgss,jdk.unsupported,jdk.zipfs \
         --strip-debug \
         --no-man-pages \
         --no-header-files \
         --compress=zip-6 \
         --output /opt/jre \
    && JAVA_HOME=/opt/jre /opt/ozone/bin/ozone --validate classpath ozone-cli-local \
    && JAVA_HOME=/opt/jre /opt/ozone/bin/ozone --validate classpath ozone-cli-other

FROM ubuntu:22.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 1000 ozone \
    && useradd -u 1000 -g 1000 -m -s /bin/bash ozone \
    && mkdir -p /data /tmp/ozone/logs /home/ozone/.ozone \
    && ln -s /data /home/ozone/.ozone/local \
    && chown -R ozone:ozone /data /tmp/ozone /home/ozone/.ozone

COPY --from=builder --chown=ozone:ozone /opt/jre /opt/jre
COPY --from=builder --chown=ozone:ozone /opt/ozone /opt/ozone

ENV JAVA_HOME=/opt/jre \
    OZONE_HOME=/opt/ozone \
    OZONE_LOG_DIR=/tmp/ozone/logs \
    PATH=/opt/ozone/bin:/opt/jre/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

USER ozone
WORKDIR /opt/ozone

VOLUME ["/data"]
EXPOSE 9878

HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=6 \
  CMD curl -fsS http://127.0.0.1:9878/-/ready >/dev/null || exit 1

ENTRYPOINT ["/opt/ozone/bin/ozone", "local", "run", "--s3-bind-host", "0.0.0.0", "--s3g-port", "9878"]
