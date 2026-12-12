#!/bin/sh
set -eu

PUID="${PUID:-1000}"
PGID="${PGID:-1000}"
DATA_DIR="${DATA_DIR:-/data}"
DOWNLOAD_DIR="${DOWNLOAD_DIR:-/downloads}"

# Create or adjust group
if ! getent group appgroup >/dev/null 2>&1; then
    if getent group "${PGID}" >/dev/null 2>&1; then
        EXISTING_GROUP="$(getent group "${PGID}" | cut -d: -f1)"
        GROUP_NAME="${EXISTING_GROUP}"
    else
        groupadd -g "${PGID}" appgroup
        GROUP_NAME="appgroup"
    fi
else
    groupmod -o -g "${PGID}" appgroup
    GROUP_NAME="appgroup"
fi

# Create or adjust user
if ! id -u appuser >/dev/null 2>&1; then
    useradd -u "${PUID}" -g "${GROUP_NAME}" -d /app -s /bin/sh -M appuser 2>/dev/null || \
    useradd -o -u "${PUID}" -g "${GROUP_NAME}" -d /app -s /bin/sh -M appuser
else
    usermod -o -u "${PUID}" -g "${GROUP_NAME}" appuser
fi

mkdir -p "${DATA_DIR}" "${DATA_DIR}/tmp" "${DOWNLOAD_DIR}/telegram" "${DOWNLOAD_DIR}/twitter"

# Own internal data dir; only ensure download roots exist without recursive chown on huge NAS libraries
chown -R "${PUID}:${PGID}" "${DATA_DIR}" || true
chown "${PUID}:${PGID}" "${DOWNLOAD_DIR}" "${DOWNLOAD_DIR}/telegram" "${DOWNLOAD_DIR}/twitter" 2>/dev/null || true

exec gosu "${PUID}:${PGID}" "$@"
