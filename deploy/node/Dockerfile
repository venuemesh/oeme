# syntax=docker/dockerfile:1
# SPDX-License-Identifier: Apache-2.0
# From the repository root: docker build -f deploy/node/Dockerfile -t oeme-node .
# --build-arg COMMIT=<sha> names the build in --version (.git is not sent); PGO=0: no profile;
# PGO_PROFILE=<dir>: a kept .gcda folder of g++ 14, in the context but not in build/; no training.
ARG DEBIAN=debian:trixie-slim@sha256:d7e12182ce18b85b93007c1dedf31f2d29e01ccf3182cc4017c709b6259bc132
# apt installs from snapshot.debian.org as of this date, so a rebuild gets the same versions;
# move it together with DEBIAN's digest. Empty: the live mirrors.
ARG DEBIAN_SNAPSHOT=20261226T000000Z

FROM ${DEBIAN} AS build
ARG DEBIAN_SNAPSHOT
RUN set -eu; \
    if [ -n "$DEBIAN_SNAPSHOT" ]; then \
        sources=/etc/apt/sources.list.d/debian.sources; \
        sed -i \
            -e "s|^URIs: http://deb.debian.org/debian-security/*$|URIs: http://snapshot.debian.org/archive/debian-security/$DEBIAN_SNAPSHOT/|" \
            -e "s|^URIs: http://deb.debian.org/debian/*$|URIs: http://snapshot.debian.org/archive/debian/$DEBIAN_SNAPSHOT/|" \
            "$sources"; \
        grep -q "snapshot.debian.org/archive/debian/$DEBIAN_SNAPSHOT/" "$sources"; \
        printf 'Acquire::Check-Valid-Until "false";\nAcquire::Retries "5";\n' \
            > /etc/apt/apt.conf.d/80snapshot; \
    fi
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      g++-14 libstdc++-14-dev cmake ninja-build git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ARG PGO=1
ARG PGO_PROFILE=
ARG COMMIT=unknown
RUN set -eu; \
    mkdir -p /out; \
    if [ "$PGO" = 1 ]; then \
        PGO_PROFILE="${PGO_PROFILE:+/src/$PGO_PROFILE}" PGO_TARGETS="oeme-node oeme-config" \
            PGO_USE_ARGS="-DOEME_DEBUG_INFO=ON -DOEME_GIT_COMMIT=$COMMIT" \
            bench/scripts/pgo.sh; \
        dir=build/pgo-use; \
    else \
        cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release \
              -DCMAKE_C_COMPILER=gcc-14 -DCMAKE_CXX_COMPILER=g++-14 \
              -DOEME_BUILD_TESTS=OFF -DOEME_BUILD_BENCH=OFF -DOEME_DEBUG_INFO=ON \
              -DOEME_GIT_COMMIT="$COMMIT"; \
        cmake --build build/release --target oeme-node oeme-config; \
        dir=build/release; \
    fi; \
    mkdir -p /symbols; \
    cp "$dir/src/app/oeme-node" "$dir/src/config/oeme-config" /out/; \
    for binary in oeme-node oeme-config; do \
        objcopy --only-keep-debug "/out/$binary" "/symbols/$binary.debug"; \
        strip --strip-debug --strip-unneeded "/out/$binary"; \
        objcopy --add-gnu-debuglink="/symbols/$binary.debug" "/out/$binary"; \
    done; \
    /out/oeme-node --version; \
    dpkg-query -W -f '${Package}\t${Version}\t${Architecture}\n' | sort > /symbols/build-packages.tsv

# --target symbols -o DIR exports this build's debug files and build-packages.tsv (for the SBOM).
FROM scratch AS symbols
COPY --from=build /symbols/ /

# release.sh exports this stage and builds the image from it (--build-context artifacts=DIR), so
# the image and its shipped symbols come from one build; a plain build uses the build stage.
FROM scratch AS artifacts
COPY --from=build /out/ /bin/
COPY --from=build /symbols/ /symbols/

FROM ${DEBIAN}
RUN useradd --system --user-group --home-dir /var/lib/oeme --shell /usr/sbin/nologin oeme \
 && mkdir -p /etc/oeme /var/lib/oeme \
 && chown oeme:oeme /var/lib/oeme
COPY --from=artifacts /bin/ /usr/local/bin/
COPY deploy/config/ /usr/local/share/oeme/config/
# LZ4's licence requires its text with every binary copy.
COPY LICENSE NOTICE THIRD-PARTY-NOTICES /usr/share/doc/oeme/
# The path journal.archive_command names in the examples: without the script the command exits
# 127, nothing is archived or deleted, and the disk fills.
COPY --chmod=0755 deploy/node/archive-copy.sh deploy/node/restore.sh deploy/node/healthcheck.sh \
    /usr/local/share/oeme/scripts/
USER oeme
WORKDIR /var/lib/oeme
VOLUME /var/lib/oeme
# gateway.port and feed.port are 0 (off) by default: 9000 and 9200 are suggestions. Replication is
# on 9500 because a node exporter on the host holds 9100.
EXPOSE 9500 9300 9400 9000 9200
# healthcheck.sh reads metrics.address/port from HEALTHCHECK_CONFIG (or HEALTHCHECK_ADDRESS/PORT);
# with metrics.port 0 there is no /livez: use --no-healthcheck. start-period covers a replay.
ENV HEALTHCHECK_CONFIG=/etc/oeme/node.toml HEALTHCHECK_ADDRESS= HEALTHCHECK_PORT=
HEALTHCHECK --interval=10s --timeout=3s --start-period=15m --retries=3 \
    CMD ["/usr/local/share/oeme/scripts/healthcheck.sh"]
# On SIGTERM it answers what is in the ring and takes a snapshot: give it time (docker stop -t).
STOPSIGNAL SIGTERM
ENTRYPOINT ["oeme-node"]
CMD ["/etc/oeme/node.toml"]
