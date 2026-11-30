#!/bin/sh
# Доступ к опубликованному порту PostgreSQL центра — только с Ситуационного
# центра (задание S4-T2, deploy/README §2в). docker публикует порт правилами
# iptables в обход ufw, поэтому фильтр — в цепочке DOCKER-USER, которую
# docker не трогает. Пакет в ней уже после DNAT (адрес назначения — адрес
# контейнера), поэтому сравнение идёт по ИСХОДНОМУ адресу и порту соединения
# (conntrack), и только в направлении клиент → сервер (--ctdir ORIGINAL):
# ответы сервера проходят как обычно.
#
# Идемпотентно: свои правила снимает и ставит заново в начало цепочки.
# Запускается службой vesy-pg-firewall.service после каждого старта docker.
set -eu

ADDR=192.168.140.70
PORT=5432
ALLOW=192.168.6.139
TAG=vesy-pg-s4t2

# цепочку создаёт docker; если её нет или в неё никто не переходит (docker
# переведён на nftables, не запущен), правило бесполезно — падаем громко,
# служба покажет failed
if ! iptables -C FORWARD -j DOCKER-USER 2>/dev/null; then
    echo "vesy-pg-firewall: цепочки DOCKER-USER нет в FORWARD — docker не запущен или не на iptables; правило НЕ поставлено" >&2
    exit 1
fi

match="-p tcp -m conntrack --ctdir ORIGINAL --ctorigdst $ADDR --ctorigdstport $PORT"
# shellcheck disable=SC2086 # match — список аргументов, разбиение нужно
while iptables -D DOCKER-USER $match -s "$ALLOW" -m comment --comment "$TAG" -j RETURN 2>/dev/null; do :; done
# shellcheck disable=SC2086
while iptables -D DOCKER-USER $match -m comment --comment "$TAG" -j DROP 2>/dev/null; do :; done

# вставка в начало: сначала DROP, затем RETURN перед ним
# shellcheck disable=SC2086
iptables -I DOCKER-USER 1 $match -m comment --comment "$TAG" -j DROP
# shellcheck disable=SC2086
iptables -I DOCKER-USER 1 $match -s "$ALLOW" -m comment --comment "$TAG" -j RETURN
