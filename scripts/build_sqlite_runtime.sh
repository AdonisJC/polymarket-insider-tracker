#!/usr/bin/env bash
set -euo pipefail

VERSION="3.53.3"
ARCHIVE_VERSION="3530300"
SHA3_256="98f2b3f3c11be6a03ea32346937b032c2472ebbd7a716bed36ca2f5693e7ce8b"
ROOT="${POLYMARKET_SQLITE_ROOT:-/srv/polymarket-insider-tracker/shared/sqlite}"
PREFIX="${ROOT}/${VERSION}"
CURRENT="${ROOT}/current"
PYTHON="${POLYMARKET_SQLITE_VERIFY_PYTHON:-/srv/polymarket-insider-tracker/shared/venv/bin/python}"

mkdir -p "${ROOT}"
if [[ ! -f "${PREFIX}/lib/libsqlite3.so.0" ]]; then
  BUILD_DIR="$(mktemp -d "${ROOT}/build-${VERSION}-XXXXXX")"
  trap 'rm -rf -- "${BUILD_DIR}"' EXIT
  ARCHIVE="${BUILD_DIR}/sqlite-autoconf-${ARCHIVE_VERSION}.tar.gz"
  curl --fail --location --retry 4 --connect-timeout 20 \
    "https://www.sqlite.org/2026/sqlite-autoconf-${ARCHIVE_VERSION}.tar.gz" \
    --output "${ARCHIVE}"
  ACTUAL="$(openssl dgst -sha3-256 "${ARCHIVE}" | awk '{print $NF}')"
  if [[ "${ACTUAL}" != "${SHA3_256}" ]]; then
    echo "SQLite source SHA3-256 mismatch" >&2
    exit 1
  fi
  tar -xzf "${ARCHIVE}" -C "${BUILD_DIR}"
  cd -- "${BUILD_DIR}/sqlite-autoconf-${ARCHIVE_VERSION}"
  ./configure --prefix="${PREFIX}" --disable-static --enable-shared
  make -j"$(nproc)"
  make install
fi

ln -sfn "${PREFIX}" "${ROOT}/.current-${VERSION}"
mv -Tf "${ROOT}/.current-${VERSION}" "${CURRENT}"
LD_LIBRARY_PATH="${PREFIX}/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" \
  "${PYTHON}" - <<PY
import sqlite3
assert sqlite3.sqlite_version == "${VERSION}", sqlite3.sqlite_version
print(sqlite3.sqlite_version)
PY
