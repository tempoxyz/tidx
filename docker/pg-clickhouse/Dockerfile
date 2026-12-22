# syntax=docker/dockerfile:1

ARG CNPG_BASE=ghcr.io/cloudnative-pg/postgresql:18.6-minimal-trixie
ARG PG_MAJOR=18
# PostgreSQL minor release installed from PGDG on top of CNPG_BASE, so the
# image can move to a new minor release before CloudNativePG publishes it.
ARG PG_VERSION=18.7

FROM ${CNPG_BASE} AS build

ARG PG_MAJOR
ARG PG_VERSION

USER root
WORKDIR /work

# PGDG's main repository keeps only the newest minor release; its archive
# keeps every release, so PG_VERSION stays installable after the next one.
# The archive also carries prereleases, so it gets a low pin priority: only
# packages pinned to an exact version below come from it.
RUN . /etc/os-release \
    && printf 'Types: deb\nURIs: https://apt-archive.postgresql.org/pub/repos/apt\nSuites: %s-pgdg-archive\nComponents: main\nSigned-By: /usr/share/postgresql-common/pgdg/apt.postgresql.org.gpg\n' \
        "${VERSION_CODENAME}" > /etc/apt/sources.list.d/pgdg-archive.sources \
    && printf 'Package: *\nPin: origin apt-archive.postgresql.org\nPin-Priority: 100\n' \
        > /etc/apt/preferences.d/pgdg-archive

COPY src/ .

RUN apt-get update && apt-get install -y --no-install-recommends \
        g++ \
        libcurl4-openssl-dev \
        libicu-dev \
        liblz4-dev \
        libre2-dev \
        libssl-dev \
        libzstd-dev \
        make \
        pgxnclient \
        "postgresql-${PG_MAJOR}=${PG_VERSION}-*" \
        "postgresql-client-${PG_MAJOR}=${PG_VERSION}-*" \
        libpq-dev \
        "postgresql-server-dev-${PG_MAJOR}=${PG_VERSION}-*" \
        unzip \
        uuid-dev \
    && rm -rf /var/lib/apt/lists/*

RUN make -j"$(nproc)" && make install DESTDIR=/dest

# pg_clickhouse's re2 PostgreSQL dependency is not packaged by PGDG.
RUN cd /tmp \
    && pgxn download re2 \
    && unzip re2-*.zip \
    && rm re2-*.zip \
    && cd re2-* \
    && make -j"$(nproc)" \
    && make install DESTDIR=/dest

FROM ${CNPG_BASE}

ARG PG_MAJOR
ARG PG_VERSION

USER root

# PGDG's main repository keeps only the newest minor release; its archive
# keeps every release, so PG_VERSION stays installable after the next one.
# The archive also carries prereleases, so it gets a low pin priority: only
# packages pinned to an exact version below come from it.
RUN . /etc/os-release \
    && printf 'Types: deb\nURIs: https://apt-archive.postgresql.org/pub/repos/apt\nSuites: %s-pgdg-archive\nComponents: main\nSigned-By: /usr/share/postgresql-common/pgdg/apt.postgresql.org.gpg\n' \
        "${VERSION_CODENAME}" > /etc/apt/sources.list.d/pgdg-archive.sources \
    && printf 'Package: *\nPin: origin apt-archive.postgresql.org\nPin-Priority: 100\n' \
        > /etc/apt/preferences.d/pgdg-archive

RUN apt-get update && apt-get install -y --no-install-recommends \
        "postgresql-${PG_MAJOR}=${PG_VERSION}-*" \
        "postgresql-client-${PG_MAJOR}=${PG_VERSION}-*" \
        libpq5 \
        ca-certificates \
        libcurl4t64 \
        liblz4-1 \
        libre2-11 \
        libzstd1 \
        uuid \
    && apt-get clean \
    && rm -rf /var/cache/apt/* /var/lib/apt/lists/*

COPY --chmod=644 --from=build \
    /dest/usr/share/postgresql/${PG_MAJOR}/extension/*.* \
    /usr/share/postgresql/${PG_MAJOR}/extension/

# The previous image shipped an unreleased 0.4 catalog.
COPY --chmod=644 pg_clickhouse--0.4--0.11.sql /usr/share/postgresql/${PG_MAJOR}/extension/

COPY --chmod=755 --from=build \
    /dest/usr/lib/postgresql/${PG_MAJOR}/lib/*.so* \
    /usr/lib/postgresql/${PG_MAJOR}/lib/

COPY --chmod=644 --from=build \
    /dest/usr/lib/postgresql/${PG_MAJOR}/lib/bitcode/*.bc \
    /usr/lib/postgresql/${PG_MAJOR}/lib/bitcode/
COPY --chmod=644 --from=build \
    /dest/usr/lib/postgresql/${PG_MAJOR}/lib/bitcode/pg_clickhouse/src/*.bc \
    /usr/lib/postgresql/${PG_MAJOR}/lib/bitcode/pg_clickhouse/src/

RUN /usr/lib/postgresql/${PG_MAJOR}/bin/postgres --version | grep -Fq " ${PG_VERSION} " \
    && test -f /usr/lib/postgresql/${PG_MAJOR}/lib/pg_clickhouse.so \
    && test -f /usr/lib/postgresql/${PG_MAJOR}/lib/re2.so \
    && test -f /usr/share/postgresql/${PG_MAJOR}/extension/pg_clickhouse.control \
    && test -f /usr/share/postgresql/${PG_MAJOR}/extension/re2.control \
    && ldd /usr/lib/postgresql/${PG_MAJOR}/lib/pg_clickhouse.so > /tmp/pg_clickhouse.ldd \
    && ldd /usr/lib/postgresql/${PG_MAJOR}/lib/re2.so > /tmp/re2.ldd \
    && ! grep -q 'not found' /tmp/pg_clickhouse.ldd /tmp/re2.ldd \
    && rm /tmp/pg_clickhouse.ldd /tmp/re2.ldd

# CloudNativePG operand images run PostgreSQL as uid 26.
USER 26
