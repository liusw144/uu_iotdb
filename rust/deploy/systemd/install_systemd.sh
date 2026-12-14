#!/usr/bin/env bash
# Installs UU-IoTDB systemd units and logrotate policy on Ubuntu/Debian/RHEL.
# Usage: sudo ./install_systemd.sh /path/to/uu-iotdb/sbin

set -euo pipefail

BIN_DIR="${1:-./sbin}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ $EUID -ne 0 ]]; then
  echo "Please run as root (sudo $0 $BIN_DIR)" >&2
  exit 1
fi

id -u uu-iotdb >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin uu-iotdb
mkdir -p /var/lib/uu-iotdb/data /var/lib/uu-iotdb/confignode /var/log/uu-iotdb
chown -R uu-iotdb:uu-iotdb /var/lib/uu-iotdb /var/log/uu-iotdb

install -m 0755 "$BIN_DIR/iotdb-datanode" /usr/local/bin/iotdb-datanode
install -m 0755 "$BIN_DIR/iotdb-confignode" /usr/local/bin/iotdb-confignode
install -m 0755 "$BIN_DIR/iotdb-tools" /usr/local/bin/iotdb-tools

install -m 0644 "$SCRIPT_DIR/uu-iotdb-datanode.service" /etc/systemd/system/
install -m 0644 "$SCRIPT_DIR/uu-iotdb-confignode.service" /etc/systemd/system/
install -m 0644 "$SCRIPT_DIR/uu-iotdb.logrotate" /etc/logrotate.d/uu-iotdb

systemctl daemon-reload
echo "Installed UU-IoTDB systemd services."
echo "Start DataNode: sudo systemctl enable --now uu-iotdb-datanode"
echo "Check status  : sudo systemctl status uu-iotdb-datanode"
