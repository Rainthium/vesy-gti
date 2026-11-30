#!/bin/sh
# Установка фильтра порта PostgreSQL центра (S4-T2). Запускает Игорь НА ВМ
# под sudo ДО выката compose с опубликованным портом 5432:
#
#   cd ~/vesy-gti/deploy/firewall && sudo ./install.sh
#
# Ставит скрипт в /usr/local/sbin, службу systemd (переживает перезагрузку
# и перезапуск docker), включает её и показывает цепочку DOCKER-USER.
set -eu
cd "$(dirname "$0")"
install -m 0755 -o root -g root vesy-pg-firewall.sh /usr/local/sbin/vesy-pg-firewall.sh
install -m 0644 -o root -g root vesy-pg-firewall.service /etc/systemd/system/vesy-pg-firewall.service
systemctl daemon-reload
systemctl enable vesy-pg-firewall.service
systemctl restart vesy-pg-firewall.service
systemctl --no-pager --lines=0 status vesy-pg-firewall.service || true
iptables -S DOCKER-USER
