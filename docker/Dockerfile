# syntax=docker/dockerfile:1
# SPDX-License-Identifier: Apache-2.0
FROM debian:trixie-slim@sha256:d7e12182ce18b85b93007c1dedf31f2d29e01ccf3182cc4017c709b6259bc132

# Move together with the base image's digest; empty means the live mirrors.
ARG DEBIAN_SNAPSHOT=20261226T000000Z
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
      g++-14 \
      libstdc++-14-dev \
      clang-19 \
      clang-tidy-19 \
      clang-format-19 \
      lld-19 \
      libclang-rt-19-dev \
      llvm-19 \
      binutils \
      cmake \
      ninja-build \
      ccache \
      make \
      pkg-config \
      git \
      ca-certificates \
      gdb \
      linux-perf \
 && rm -rf /var/lib/apt/lists/*

# llvm-symbolizer on PATH: without it the sanitizers silently report raw addresses.
RUN update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-14 100 \
 && update-alternatives --install /usr/bin/g++ g++ /usr/bin/g++-14 100 \
 && update-alternatives --install /usr/bin/cc  cc  /usr/bin/gcc-14 100 \
 && update-alternatives --install /usr/bin/c++ c++ /usr/bin/g++-14 100 \
 && update-alternatives --install /usr/bin/clang   clang   /usr/bin/clang-19   100 \
 && update-alternatives --install /usr/bin/clang++ clang++ /usr/bin/clang++-19 100 \
 && update-alternatives --install /usr/bin/llvm-symbolizer llvm-symbolizer \
        /usr/lib/llvm-19/bin/llvm-symbolizer 100

ENV CC=gcc-14 \
    CXX=g++-14 \
    CCACHE_DIR=/ccache \
    CCACHE_MAXSIZE=5G \
    OEME_COMPILER_LAUNCHER=ccache \
    CMAKE_GENERATOR=Ninja

WORKDIR /work

# Static DPDK with only the drivers used: oeme_bench carries it, its hosts need no DPDK. Meson's
# shared libraries are deleted so that every link, the debug tests' too, takes the archives.
ADD --checksum=sha256:3719acc586b310c4f60ba230683bf4f1e12c6f2f5bee11f7c01b1bbd0ded7490 \
    https://fast.dpdk.org/rel/dpdk-25.11.3.tar.xz /tmp/dpdk.tar.xz
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      meson \
      python3-pyelftools \
      libnuma-dev \
      xz-utils \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir /tmp/dpdk && tar xf /tmp/dpdk.tar.xz -C /tmp/dpdk --strip-components=1 \
 && cd /tmp/dpdk \
 && meson setup build --prefix=/opt/dpdk --libdir=lib \
      -Ddefault_library=static -Dplatform=generic -Dcpu_instruction_set=x86-64-v2 \
      -Denable_drivers=bus/pci,bus/vdev,mempool/ring,net/r8169,net/ring \
      -Ddisable_apps='*' -Dtests=false -Denable_docs=false -Dexamples= -Dmax_numa_nodes=1 \
 && ninja -C build install \
 && find /opt/dpdk -name '*.so*' -delete \
 && cd / && rm -rf /tmp/dpdk /tmp/dpdk.tar.xz
ENV PKG_CONFIG_PATH=/opt/dpdk/lib/pkgconfig
