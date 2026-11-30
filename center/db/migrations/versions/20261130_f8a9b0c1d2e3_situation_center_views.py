"""Витрина ``sc`` и роль ``situation_center`` для Ситуационного центра (30.11.2026).

Задание S4-T2 Ситуационного центра ОАО «ГТИ», контракт
``docs/contracts/situation-center-v1.md`` (версия 1.0). Ситуационный центр
читает базу центра отдельной ролью ТОЛЬКО через представления схемы ``sc``:
без хешей токенов, адресов камер с учётками, полезной нагрузки запросов АИС
и текстов ошибок. Представления — только выбор полей, без правил и расчётов
(правила «Отчётов» Ситуационный центр считает сам); единственное
вычисление — весы команды АИС в ``sc.ais_commands``, тем же способом, что
``center.reports._refusal_scale``.

Роль — объект кластера, а не базы: создаётся, если её ещё нет (тестовые
базы ``ves_test_*`` живут в одном кластере), атрибуты и настройки
приводятся к заданию при каждом прогоне. Пароля миграция не задаёт —
его ставит Игорь на ВМ (deploy/README §2в). Откат убирает схему ``sc`` и
права роли в ЭТОЙ базе, а саму роль оставляет: у неё могут быть права в
других базах кластера, и пароль, заданный на ВМ, не должен теряться при
откате; без прав в базе роль безвредна.

Права PUBLIC, которые роль иначе унаследовала бы: ``USAGE`` на схему
``public``, ``TEMP`` на базу (временные таблицы создаются и в транзакции
«только чтение») и ``EXECUTE`` на функции с побочным эффектом (блокировки,
большие объекты, запись в WAL). Рабочая роль центра ``ves`` — владелец базы
и суперпользователь, её отзыв не задевает.

Revision ID: f8a9b0c1d2e3
Revises: e7f8a9b0c1d2
"""

from __future__ import annotations

from alembic import op

revision: str = "f8a9b0c1d2e3"
down_revision: str | None = "e7f8a9b0c1d2"
branch_labels = None
depends_on = None

ROLE = "situation_center"
CONTRACT_VERSION = "1.0"

# Функции, которые PUBLIC по умолчанию вызывает и которые дают роли «только на
# чтение» побочный эффект (находка ревью 30.11.2026): advisory-блокировки —
# держа ключ реестра тар (repo._TARE_CHANGES_LOCK_KEY), читатель остановил бы
# сохранение тарирований во всём центре; создание больших объектов — запись в
# pg_largeobject (диск ВМ); pg_logical_emit_message — запись в WAL. Права на
# функции pg_catalog — в каталоге базы: отзыв действует только в ней, а ves —
# суперпользователь (ей не мешает). Серверный lo_import у PUBLIC отозван уже
# в самом PostgreSQL — его здесь нет, чтобы откат не выдал лишнего.
_PUBLIC_FUNCTIONS_REVOKED = (
    *(
        f"pg_catalog.{name}({args})"
        for name in (
            "pg_advisory_lock",
            "pg_advisory_lock_shared",
            "pg_advisory_xact_lock",
            "pg_advisory_xact_lock_shared",
            "pg_try_advisory_lock",
            "pg_try_advisory_lock_shared",
            "pg_try_advisory_xact_lock",
            "pg_try_advisory_xact_lock_shared",
        )
        for args in ("bigint", "integer, integer")
    ),
    "pg_catalog.lo_creat(integer)",
    "pg_catalog.lo_create(oid)",
    "pg_catalog.lo_from_bytea(oid, bytea)",
    "pg_catalog.pg_logical_emit_message(boolean, text, text)",
    "pg_catalog.pg_logical_emit_message(boolean, text, bytea)",
)

# Представления без условия отбора: только выбор полей.
_PLAIN_VIEWS: dict[str, str] = {
    "sites": "SELECT id, code, name, customs_code FROM public.sites",
    "scales": """
        SELECT id, site_id, name, kind, indicator_model, manual_allowed,
               verif_number, verif_date, verif_until, ais_object, ais_scale_no
        FROM public.scales
    """,
    "cameras": "SELECT id, scale_id, role FROM public.cameras",
    "agents": """
        SELECT id, scale_id, version, channel, status, last_seen_at
        FROM public.agents
    """,
    "agent_operators": """
        SELECT scale_id, login, full_name, is_active, from_center, reported_at
        FROM public.agent_operators
    """,
    # все записи журнала, в том числе перенесённые из АИС (imported) и
    # записи-сторно: правила отбора — на стороне Ситуационного центра
    # (перенесённые тарирования нужны ему для причин «без нетто»);
    # message отдаётся только как причина сторно
    "weighings": """
        SELECT id, uuid, scale_id, operation, code, massa, unit, stable,
               weighed_at, created_at, vehicle_number, trailer_number,
               tare_weighing_id, tare_value, netto, source, operator,
               storno_of,
               CASE WHEN storno_of IS NOT NULL THEN message END AS storno_reason
        FROM public.weighings
    """,
    "weighing_photos": "SELECT weighing_id, role FROM public.weighing_photos",
    "weighing_ais_refs": """
        SELECT weighing_id, ais_ref, origin, linked_at FROM public.weighing_ais_refs
    """,
    "tare_rejections": """
        SELECT id, uuid, scale_id, rejected_at, vehicle_number, trailer_number,
               operator, ais_ref, code, tare_limit_kg, massa_kg
        FROM public.tare_rejections
    """,
    # сверх списка задания S4-T2 (разрешено им же): «Сцепки к перетарированию»
    # отчёта сверяются с действующей тарой реестра «сейчас»
    "tare_registry": """
        SELECT vehicle_number, trailer_number, weighing_id, tare_value, tared_at
        FROM public.tare_registry
    """,
    "monitoring_events": """
        SELECT id, scale_id, kind, severity, created_at FROM public.monitoring_events
    """,
    "weighing_events": """
        SELECT id, weighing_id, event_type, created_at, published_at, attempts,
               last_error IS NOT NULL AS has_error
        FROM public.weighing_events
    """,
    "customs_events": """
        SELECT id, event_type, weighing_id, rejection_id, created_at, published_at,
               attempts, last_error IS NOT NULL AS has_error
        FROM public.customs_events
    """,
}

# Команды АИС из журнала: весы определяются как в center.reports._refusal_scale —
# по details.scale_id (v2), если это число (несуществующие весы — NULL, без
# перехода к маршруту v1); иначе по legacy-маршруту v1 (ip_address + autoscale
# запроса; порт, как и в отчёте, не участвует). Сравнение через numeric:
# ведущие нули и длинные числа не роняют приведение и совпадают с int() Python.
_AIS_COMMANDS = r"""
    SELECT a.id,
           a.at,
           a.action,
           a.details ->> 'code' AS code,
           CASE
               WHEN (a.details ->> 'scale_id') ~ '^[0-9]+$' THEN (
                   SELECT s.id FROM public.scales s
                   WHERE s.id::numeric = (a.details ->> 'scale_id')::numeric
               )
               WHEN nullif(a.details -> 'request' ->> 'ip_address', '') IS NOT NULL
                    AND (a.details -> 'request' ->> 'autoscale') ~ '^[0-9]+$' THEN (
                   SELECT s.id FROM public.scales s
                   WHERE s.legacy_ip = (a.details -> 'request' ->> 'ip_address')
                     AND s.legacy_autoscale::numeric
                         = (a.details -> 'request' ->> 'autoscale')::numeric
                   ORDER BY s.id
                   LIMIT 1
               )
           END AS scale_id
    FROM public.audit_log a
    WHERE a.action IN ('weigh_request_v1', 'weigh_request_v2')
"""


def upgrade() -> None:
    # роль: создать, если нет; атрибуты и настройки — всегда по заданию
    op.execute(
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
                CREATE ROLE {ROLE} LOGIN;
            END IF;
        END
        $$;
        """
    )
    op.execute(
        f"ALTER ROLE {ROLE} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
        "NOBYPASSRLS CONNECTION LIMIT 3"
    )
    op.execute(f"ALTER ROLE {ROLE} SET default_transaction_read_only = on")
    op.execute(f"ALTER ROLE {ROLE} SET statement_timeout = '60s'")
    op.execute(f"ALTER ROLE {ROLE} SET lock_timeout = '5s'")
    op.execute(f"ALTER ROLE {ROLE} SET idle_in_transaction_session_timeout = '60s'")

    # витрина
    op.execute("CREATE SCHEMA sc")
    op.execute("REVOKE ALL ON SCHEMA sc FROM PUBLIC")
    # будущие представления витрины роль читает без отдельного GRANT
    op.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA sc GRANT SELECT ON TABLES TO {ROLE}")
    for name, query in _PLAIN_VIEWS.items():
        op.execute(f"CREATE VIEW sc.{name} AS {query}")
    op.execute(f"CREATE VIEW sc.ais_commands WITH (security_barrier) AS {_AIS_COMMANDS}")
    # версия витрины и момент миграции — константы представления
    op.execute(
        f"""
        DO $$
        BEGIN
            EXECUTE format(
                'CREATE VIEW sc.contract AS SELECT %L::text AS version, '
                '%L::timestamptz AS migrated_at',
                '{CONTRACT_VERSION}', now()
            );
        END
        $$;
        """
    )

    # права роли: подключение к ЭТОЙ базе, схема sc и её представления
    op.execute(
        f"""
        DO $$
        BEGIN
            EXECUTE format('GRANT CONNECT ON DATABASE %I TO {ROLE}', current_database());
            EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
        END
        $$;
        """
    )
    op.execute(f"GRANT USAGE ON SCHEMA sc TO {ROLE}")
    op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA sc TO {ROLE}")
    # на public — ничего: отзываем унаследованное от PUBLIC право видеть схему
    op.execute("REVOKE USAGE ON SCHEMA public FROM PUBLIC")
    # функции с побочным эффектом, доступные PUBLIC (см. _PUBLIC_FUNCTIONS_REVOKED)
    for signature in _PUBLIC_FUNCTIONS_REVOKED:
        op.execute(f"REVOKE EXECUTE ON FUNCTION {signature} FROM PUBLIC")


def downgrade() -> None:
    for signature in _PUBLIC_FUNCTIONS_REVOKED:
        op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO PUBLIC")
    op.execute("GRANT USAGE ON SCHEMA public TO PUBLIC")
    op.execute(
        f"""
        DO $$
        BEGIN
            EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO PUBLIC', current_database());
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
                EXECUTE format('REVOKE CONNECT ON DATABASE %I FROM {ROLE}', current_database());
                ALTER DEFAULT PRIVILEGES IN SCHEMA sc REVOKE SELECT ON TABLES FROM {ROLE};
            END IF;
        END
        $$;
        """
    )
    op.execute("DROP SCHEMA sc CASCADE")
