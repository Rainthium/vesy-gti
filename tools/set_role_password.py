"""Задать пароль роли PostgreSQL центра из файла секрета, не показывая его.

Для роли Ситуационного центра ``situation_center`` (задание S4-T2,
deploy/README §2в): пароль читается из stdin (файл секрета на ВМ), в
консоль, историю шелла, аргументы процесса и журнал PostgreSQL не попадает —
на сервер уходит готовый верификатор SCRAM-SHA-256, посчитанный здесь же
(libpq ``PQencryptPasswordConn``), а не открытый пароль.

    docker compose exec -T app uv run --no-sync python -m tools.set_role_password \
        situation_center < ~/situation-center-db-password.txt

Подключение — по ``DATABASE_URL`` (роль центра ``ves``).
"""

from __future__ import annotations

import argparse
import re
import sys

import psycopg
from psycopg import sql

from center.db.session import database_url

MIN_LENGTH = 20
_ROLE_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class PasswordError(ValueError):
    """Пароль или роль не годятся; текст — для консоли (без пароля)."""


def libpq_dsn(url: str) -> str:
    """Адрес SQLAlchemy (``postgresql+psycopg://``) → строка подключения libpq."""
    return re.sub(r"^postgresql\+[a-z0-9]+://", "postgresql://", url)


def set_role_password(dsn: str, role: str, password: str) -> None:
    """Ставит роли пароль верификатором SCRAM-SHA-256 (роль должна существовать)."""
    if not _ROLE_NAME.match(role):
        raise PasswordError(f"недопустимое имя роли: {role!r}")
    if len(password) < MIN_LENGTH or password != password.strip() or "\n" in password:
        raise PasswordError(
            f"пароль короче {MIN_LENGTH} символов или с пробелами/переводами строк по краям"
        )
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
        if exists is None:
            raise PasswordError(f"роли {role} нет — сначала миграции (alembic upgrade head)")
        verifier = conn.pgconn.encrypt_password(
            password.encode(), role.encode(), b"scram-sha-256"
        ).decode()
        conn.execute(
            sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role), sql.Literal(verifier))
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Пароль роли БД центра из stdin (SCRAM-SHA-256)")
    parser.add_argument("role", help="имя роли, например situation_center")
    args = parser.parse_args(argv)
    if sys.stdin.isatty():
        print("пароль читается из stdin: перенаправьте файл секрета (< файл)", file=sys.stderr)
        return 2
    password = sys.stdin.read().rstrip("\r\n")
    try:
        set_role_password(libpq_dsn(database_url()), args.role, password)
    except PasswordError as exc:
        print(f"ошибка: {exc}", file=sys.stderr)
        return 1
    print(f"пароль роли {args.role} задан (SCRAM-SHA-256)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
