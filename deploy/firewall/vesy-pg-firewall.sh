#!/bin/sh
# Фильтр опубликованных портов центра в цепочке DOCKER-USER (deploy/README
# §2а и §2в). docker публикует порты правилами iptables в обход ufw, поэтому
# фильтр — в DOCKER-USER, которую docker не трогает. Пакет в ней уже после
# DNAT (адрес назначения — адрес контейнера), поэтому сравнение идёт по
# ИСХОДНОМУ адресу и порту соединения (conntrack), и только в направлении
# клиент → сервер (--ctdir ORIGINAL): ответы проходят как обычно.
#
# Исходный адрес назначения — обязательно адрес ВМ: правило «просто по
# порту» задело бы и ИСХОДЯЩИЕ соединения контейнеров на тот же порт (центр
# публикует события таможни на 192.168.0.115:5672 — их резать нельзя).
#
#   5432 PostgreSQL — только Ситуационный центр (задание S4-T2, 30.11.2026)
#   5672 RabbitMQ   — только боевой сервер АИС «СВХ» (решение Игоря 30.11.2026;
#                     аудит 04.11.2026, B6)
#
# Идемпотентно: свои правила (по метке комментария) снимает и ставит заново
# в начало цепочки. Запускается службой vesy-pg-firewall.service после
# каждого старта docker (имя службы историческое — с 30.11.2026 она ведёт
# оба порта).
set -eu

ADDR=192.168.140.70

# цепочку создаёт docker; если её нет или в неё никто не переходит (docker
# переведён на nftables, не запущен), правило бесполезно — падаем громко,
# служба покажет failed
if ! iptables -C FORWARD -j DOCKER-USER 2>/dev/null; then
    echo "vesy-pg-firewall: цепочки DOCKER-USER нет в FORWARD — docker не запущен или не на iptables; правила НЕ поставлены" >&2
    exit 1
fi

# restrict PORT TAG ALLOWED... — к ADDR:PORT пускать только ALLOWED, остальным DROP
restrict() {
    port=$1
    tag=$2
    shift 2
    # снять прежние правила с этой меткой (как бы они ни выглядели)
    iptables -S DOCKER-USER | grep -- "--comment $tag " | sed 's/^-A /-D /' |
        while read -r rule; do
            # shellcheck disable=SC2086 # rule — список аргументов iptables
            iptables $rule
        done
    match="-p tcp -m conntrack --ctdir ORIGINAL --ctorigdst $ADDR --ctorigdstport $port"
    # вставка в начало: сначала DROP, затем перед ним RETURN для разрешённых
    # shellcheck disable=SC2086 # match — список аргументов, разбиение нужно
    iptables -I DOCKER-USER 1 $match -m comment --comment "$tag" -j DROP
    for allowed in "$@"; do
        # shellcheck disable=SC2086
        iptables -I DOCKER-USER 1 $match -s "$allowed" -m comment --comment "$tag" -j RETURN
    done
}

restrict 5432 vesy-pg-s4t2 192.168.6.139
restrict 5672 vesy-amqp-ais 192.168.140.150
