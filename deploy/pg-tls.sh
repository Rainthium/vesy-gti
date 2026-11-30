#!/usr/bin/env bash
# Сертификат TLS PostgreSQL центра (задание S4-T2 Ситуационного центра,
# deploy/README §2в). Запускать НА ВМ из ~/vesy-gti/deploy ДО первого
# `docker compose up` с ssl=on (sudo не нужен — всё делает контейнер):
#
#   ./pg-tls.sh                 # создать, если нет; показать отпечаток
#   ./pg-tls.sh export FILE     # выгрузить ПУБЛИЧНУЮ часть (для Ситуационного центра)
#
# Сертификат самоподписанный, 10 лет, CN и SAN — адрес ВМ; ключ не покидает
# том ves-center_pgtls (владелец — postgres контейнера, uid 999, режим 0600).
# Ситуационный центр подключается с sslmode=verify-ca и этим файлом как
# sslrootcert. Повторный запуск сертификат не перевыпускает.
set -euo pipefail

VOLUME=ves-center_pgtls
ADDR=192.168.140.70
IMAGE=postgres:16

if [ "${1:-}" = "export" ]; then
    out="${2:?укажите файл: ./pg-tls.sh export ~/situation-center-vesy-server.crt}"
    docker run --rm -v "$VOLUME":/tls:ro "$IMAGE" cat /tls/server.crt > "$out"
    echo "публичная часть сертификата: $out"
    exit 0
fi

docker volume inspect "$VOLUME" >/dev/null 2>&1 || docker volume create "$VOLUME" >/dev/null
docker run --rm -e ADDR="$ADDR" -v "$VOLUME":/tls "$IMAGE" sh -euc '
    if [ -s /tls/server.key ] && [ -s /tls/server.crt ]; then
        echo "сертификат уже есть — не перевыпускаю"
    else
        openssl req -x509 -newkey rsa:3072 -nodes -days 3650 \
            -subj "/O=OAO GTI/OU=vesy-center/CN=$ADDR" \
            -addext "subjectAltName=IP:$ADDR" \
            -addext "basicConstraints=critical,CA:TRUE" \
            -addext "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign" \
            -keyout /tls/server.key -out /tls/server.crt 2>/dev/null
        echo "сертификат выпущен"
    fi
    chown postgres:postgres /tls/server.key /tls/server.crt
    chmod 600 /tls/server.key
    chmod 644 /tls/server.crt
    openssl x509 -in /tls/server.crt -noout -subject -enddate
    openssl x509 -in /tls/server.crt -noout -fingerprint -sha256
'
