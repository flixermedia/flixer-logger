#!/usr/bin/env bash
# Builds flixer-logger_<version>_<arch>.deb.
# Usage: ./deploy/deb/build-deb.sh <version> <amd64|arm64> [output_dir]
set -euo pipefail

VERSION="${1:?Usage: $0 <version> <amd64|arm64> [output_dir]}"
ARCH="${2:?Usage: $0 <version> <amd64|arm64> [output_dir]}"
OUT_DIR="${3:-dist-deb}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT

PKG_DIR="$STAGE/flixer-logger_${VERSION}_${ARCH}"
mkdir -p "$PKG_DIR/DEBIAN" "$PKG_DIR/usr/local/bin" "$PKG_DIR/lib/systemd/system"

(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -trimpath -ldflags="-s -w -X github.com/flixermedia/flixer-logger/internal/httpapi.Version=${VERSION}" -o "$PKG_DIR/usr/local/bin/flixer-logger" ./cmd/flixer-logger)
chmod 0755 "$PKG_DIR/usr/local/bin/flixer-logger"

cat <<'EOF' >"$PKG_DIR/lib/systemd/system/flixer-logger.service"
[Unit]
Description=Flixer Structured Log Collector
After=network.target flixer-secrets.service
Wants=flixer-secrets.service

[Service]
Type=simple
User=flixer
Group=flixer
EnvironmentFile=-/etc/flixer/flixer.env
ExecStart=/usr/local/bin/flixer-logger --data-dir /var/lib/flixer --listen 127.0.0.1:8098 --bootstrap-owner-file /var/lib/flixer/logs/logger/owner --tls-cert /var/lib/flixer/logs/logger/tls.crt --tls-key /var/lib/flixer/logs/logger/tls.key --checkpoint-dir /var/lib/flixer/logs/logger/checkpoints
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF

cat <<EOF >"$PKG_DIR/DEBIAN/control"
Package: flixer-logger
Version: ${VERSION}
Section: admin
Priority: optional
Architecture: ${ARCH}
Maintainer: Flixer Media <hello@flixer.dev>
Depends: ca-certificates
Description: Flixer structured log collector service
EOF

cat <<'EOF' >"$PKG_DIR/DEBIAN/postinst"
#!/bin/sh
set -e
if ! getent group flixer >/dev/null 2>&1; then groupadd --system flixer; fi
if ! getent passwd flixer >/dev/null 2>&1; then useradd --system --gid flixer --home-dir /var/lib/flixer --shell /usr/sbin/nologin flixer; fi
systemctl daemon-reload || true
EOF
chmod 0755 "$PKG_DIR/DEBIAN/postinst"

mkdir -p "$OUT_DIR"
dpkg-deb --build --root-owner-group "$PKG_DIR" "$OUT_DIR/flixer-logger_${VERSION}_${ARCH}.deb"
