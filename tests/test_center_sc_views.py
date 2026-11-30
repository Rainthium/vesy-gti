# ruff: noqa: F811 — фикстуры БД импортированы из tests.test_center_db
"""Витрина ``sc`` и роль ``situation_center`` для Ситуационного центра (S4-T2).

Покрытие (задание S4-T2, п. 5; контракт docs/contracts/situation-center-v1.md):
- миграция создаёт схему ``sc``, все представления (поля — ровно как в
  контракте и в задании), роль с атрибутами и настройками; повторный прогон
  и откат на ревизию назад проходят, откат оставляет роль без прав;
- под ролью ``situation_center``: каждое представление читается; отказ на
  ``public.*``, на запись куда угодно, на CREATE в ``sc``/``public`` и на
  временные таблицы; снятие «только чтения» писать не даёт;
- настоящий вход роли по паролю: настройки роли действуют (только чтение,
  таймауты), витрина читается;
- ``sc.ais_commands`` с ``code <> 'OK'`` за период = ``refusals_by_scale``
  отчёта по каждым весам (v2 по scale_id, v1 по legacy-маршруту, мусорные
  и несуществующие значения);
- ``sc.weighings``: ``storno_reason`` только у записей-сторно;
  ``has_error`` в очередях событий без текста ошибки.

Под ролью проверяется через ``SET ROLE`` (права), а вход по паролю — одним
тестом с временным паролем, который снимается в конце (роль — объект
кластера dev/CI, на бою тесты не запускаются).
"""

from __future__ import annotations

import re
import secrets
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from alembic import command
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool

from center import reports
from center.db.models import (
    Agent,
    AuditLog,
    CustomsEvent,
    MonitoringEvent,
    MonitoringSeverity,
    TareRegistry,
    WeighingEvent,
)
from shared.enums import ErrorCode, Operation
from tests.test_center_db import (
    _alembic_config,
    _database_url_env,
    _make_scale,
    _make_site,
    _make_weighing,
    db_engine,  # noqa: F401 — фикстуры тестовой БД
    db_session,  # noqa: F401
    db_url,  # noqa: F401
)

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT = REPO_ROOT / "docs" / "contracts" / "situation-center-v1.md"
ROLE = "situation_center"

# Поля витрины по заданию S4-T2 (+ sc.tare_registry сверх задания, его п. 1)
EXPECTED_COLUMNS: dict[str, list[str]] = {
    "sites": ["id", "code", "name", "customs_code"],
    "scales": [
        "id",
        "site_id",
        "name",
        "kind",
        "indicator_model",
        "manual_allowed",
        "verif_number",
        "verif_date",
        "verif_until",
        "ais_object",
        "ais_scale_no",
    ],
    "cameras": ["id", "scale_id", "role"],
    "agents": ["id", "scale_id", "version", "channel", "status", "last_seen_at"],
    "agent_operators": [
        "scale_id",
        "login",
        "full_name",
        "is_active",
        "from_center",
        "reported_at",
    ],
    "weighings": [
        "id",
        "uuid",
        "scale_id",
        "operation",
        "code",
        "massa",
        "unit",
        "stable",
        "weighed_at",
        "created_at",
        "vehicle_number",
        "trailer_number",
        "tare_weighing_id",
        "tare_value",
        "netto",
        "source",
        "operator",
        "storno_of",
        "storno_reason",
    ],
    "weighing_photos": ["weighing_id", "role"],
    "weighing_ais_refs": ["weighing_id", "ais_ref", "origin", "linked_at"],
    "tare_rejections": [
        "id",
        "uuid",
        "scale_id",
        "rejected_at",
        "vehicle_number",
        "trailer_number",
        "operator",
        "ais_ref",
        "code",
        "tare_limit_kg",
        "massa_kg",
    ],
    "tare_registry": ["vehicle_number", "trailer_number", "weighing_id", "tare_value", "tared_at"],
    "monitoring_events": ["id", "scale_id", "kind", "severity", "created_at"],
    "ais_commands": ["id", "at", "action", "code", "scale_id"],
    "weighing_events": [
        "id",
        "weighing_id",
        "event_type",
        "created_at",
        "published_at",
        "attempts",
        "has_error",
    ],
    "customs_events": [
        "id",
        "event_type",
        "weighing_id",
        "rejection_id",
        "created_at",
        "published_at",
        "attempts",
        "has_error",
    ],
    "contract": ["version", "migrated_at"],
}

# Что не должно уйти в Ситуационный центр ни под каким именем
FORBIDDEN_COLUMNS = {
    "token_hash",
    "snapshot_url",
    "rtsp_url",
    "preview_url",
    "request_payload",
    "checksum",
    "message",
    "last_error",
    "path",
    "sha256",
    "details",
    "port_cfg",
    "thresholds",
    "legacy_ip",
    "legacy_port",
    "legacy_autoscale",
    "pw_hash",
}

INSUFFICIENT_PRIVILEGE = "42501"
READ_ONLY_TRANSACTION = "25006"


# ---------------------------------------------------------------------------
# Хелперы
# ---------------------------------------------------------------------------


def _view_columns(engine: Engine) -> dict[str, list[str]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT c.table_name, c.column_name FROM information_schema.columns c "
                "JOIN information_schema.views v "
                "  ON v.table_schema = c.table_schema AND v.table_name = c.table_name "
                "WHERE c.table_schema = 'sc' ORDER BY c.table_name, c.ordinal_position"
            )
        ).all()
    result: dict[str, list[str]] = defaultdict(list)
    for table, column in rows:
        result[str(table)].append(str(column))
    return dict(result)


def _contract_columns() -> dict[str, list[str]]:
    """Поля представлений из таблиц контракта: заголовок «### `sc.X`», затем
    строки таблицы «| `поле` | …»."""
    result: dict[str, list[str]] = {}
    current: str | None = None
    for line in CONTRACT.read_text(encoding="utf-8").splitlines():
        heading = re.match(r"^### `sc\.([a-z_]+)`\s*$", line)
        if heading:
            current = heading.group(1)
            result[current] = []
            continue
        if line.startswith("## "):
            current = None
            continue
        if current is not None:
            field = re.match(r"^\| `([a-z_]+)` \|", line)
            if field:
                result[current].append(field.group(1))
    return result


@contextmanager
def _as_role(engine: Engine) -> Iterator[Connection]:
    """Соединение с правами роли (SET ROLE), откат по выходу."""
    with engine.connect() as conn:
        trans = conn.begin()
        conn.execute(text(f"SET LOCAL ROLE {ROLE}"))
        try:
            yield conn
        finally:
            trans.rollback()


def _sqlstate(exc: DBAPIError) -> str | None:
    return getattr(exc.orig, "sqlstate", None)


def _denied(engine: Engine, sql: str, *, setup: tuple[str, ...] = ()) -> str | None:
    """Выполняет SQL под ролью; возвращает SQLSTATE отказа (None — прошло)."""
    try:
        with _as_role(engine) as conn:
            for stmt in setup:
                conn.execute(text(stmt))
            conn.execute(text(sql))
    except DBAPIError as exc:
        return _sqlstate(exc)
    return None


def _graph(session: Session) -> tuple[int, int, int]:
    """Объект, весы с legacy-маршрутом и весы без него; возвращает их id."""
    site = _make_site()
    session.add(site)
    session.flush()
    legacy = _make_scale(site.id, legacy_ip="10.77.1.10", legacy_port=2020, legacy_autoscale=1)
    plain = _make_scale(
        site.id, name="Весы №2", legacy_ip=None, legacy_port=None, legacy_autoscale=None
    )
    session.add_all([legacy, plain])
    session.flush()
    return site.id, legacy.id, plain.id


# ---------------------------------------------------------------------------
# Миграция
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("db_session")
class TestMigration:
    def test_views_match_task_and_contract(self, db_engine: Engine) -> None:
        """Схема sc: ровно эти представления, поля в этом порядке — и так же в
        контракте (контракт и витрина не расходятся)."""
        actual = _view_columns(db_engine)
        assert actual == EXPECTED_COLUMNS
        assert _contract_columns() == EXPECTED_COLUMNS

    def test_no_secret_columns(self, db_engine: Engine) -> None:
        columns = {c for cols in _view_columns(db_engine).values() for c in cols}
        assert not columns & FORBIDDEN_COLUMNS

    def test_only_views_in_schema(self, db_engine: Engine) -> None:
        with db_engine.connect() as conn:
            kinds = conn.execute(
                text(
                    "SELECT DISTINCT c.relkind FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'sc'"
                )
            ).scalars()
            assert set(kinds) == {"v"}

    def test_owner_and_security_barrier(self, db_engine: Engine) -> None:
        with db_engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT c.relname, pg_get_userbyid(c.relowner), c.reloptions "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'sc'"
                )
            ).all()
            me = conn.execute(text("SELECT current_user")).scalar_one()
        assert {owner for _, owner, _ in rows} == {me}
        options = {name: opts or [] for name, _, opts in rows}
        assert "security_barrier=true" in options["ais_commands"]

    def test_contract_version(self, db_engine: Engine) -> None:
        with db_engine.connect() as conn:
            rows = conn.execute(text("SELECT version, migrated_at FROM sc.contract")).all()
        assert len(rows) == 1
        assert rows[0].version == "1.0"
        assert rows[0].migrated_at is not None

    def test_role_attributes_and_settings(self, db_engine: Engine) -> None:
        with db_engine.connect() as conn:
            role = conn.execute(
                text(
                    "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, "
                    "rolreplication, rolbypassrls, rolconnlimit, rolconfig "
                    "FROM pg_roles WHERE rolname = :r"
                ),
                {"r": ROLE},
            ).one()
        assert role.rolcanlogin is True
        assert not any(
            (
                role.rolsuper,
                role.rolcreatedb,
                role.rolcreaterole,
                role.rolreplication,
                role.rolbypassrls,
            )
        )
        assert role.rolconnlimit == 3
        assert set(role.rolconfig) == {
            "default_transaction_read_only=on",
            "statement_timeout=60s",
            "lock_timeout=5s",
            "idle_in_transaction_session_timeout=60s",
        }

    def test_privileges(self, db_engine: Engine) -> None:
        """CONNECT на базу, USAGE на sc, SELECT на представления и на будущие;
        на public — ничего, временных таблиц — нет, CREATE — нигде."""
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT has_database_privilege(:r, current_database(), 'CONNECT') AS connect,"
                    " has_database_privilege(:r, current_database(), 'TEMP') AS temp,"
                    " has_database_privilege(:r, current_database(), 'CREATE') AS create_db,"
                    " has_schema_privilege(:r, 'sc', 'USAGE') AS sc_usage,"
                    " has_schema_privilege(:r, 'sc', 'CREATE') AS sc_create,"
                    " has_schema_privilege(:r, 'public', 'USAGE') AS public_usage,"
                    " has_schema_privilege(:r, 'public', 'CREATE') AS public_create"
                ),
                {"r": ROLE},
            ).one()
            default_acl = conn.execute(
                text(
                    "SELECT array_to_string(d.defaclacl, ',') FROM pg_default_acl d "
                    "JOIN pg_namespace n ON n.oid = d.defaclnamespace "
                    "WHERE n.nspname = 'sc' AND d.defaclobjtype = 'r'"
                )
            ).scalar_one()
        assert row.connect and row.sc_usage
        assert not (row.temp or row.create_db or row.sc_create)
        assert not (row.public_usage or row.public_create)
        assert f"{ROLE}=r/" in default_acl

    def test_repeated_upgrade_is_noop(self, db_url: URL, db_engine: Engine) -> None:
        with _database_url_env(db_url):
            command.upgrade(_alembic_config(), "head")
        assert _view_columns(db_engine) == EXPECTED_COLUMNS

    def test_downgrade_keeps_role_without_rights(self, db_url: URL, db_engine: Engine) -> None:
        """Откат: схемы sc нет, права PUBLIC возвращены, роль осталась без
        права подключения; повторный upgrade всё возвращает."""
        cfg = _alembic_config()
        try:
            with _database_url_env(db_url):
                command.downgrade(cfg, "-1")
            with db_engine.connect() as conn:
                schema = conn.execute(
                    text("SELECT 1 FROM pg_namespace WHERE nspname = 'sc'")
                ).scalar()
                role = conn.execute(
                    text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": ROLE}
                ).scalar()
                row = conn.execute(
                    text(
                        "SELECT has_schema_privilege('public', 'public', 'USAGE') AS public_usage,"
                        " has_database_privilege('public', current_database(), 'TEMP') AS temp,"
                        " has_function_privilege('public', 'pg_advisory_lock(bigint)', 'EXECUTE')"
                        "   AND has_function_privilege('public', 'lo_create(oid)', 'EXECUTE')"
                        "   AND NOT has_function_privilege('public', 'lo_import(text)', 'EXECUTE')"
                        "   AS functions,"
                        " coalesce(datacl::text, '') LIKE :entry AS own_connect"
                        " FROM pg_database WHERE datname = current_database()"
                    ),
                    {"entry": f"%{ROLE}=%"},
                ).one()
            assert schema is None
            assert role == 1
            assert row.public_usage and row.temp and row.functions
            assert not row.own_connect
        finally:
            with _database_url_env(db_url):
                command.upgrade(cfg, "head")
        assert _view_columns(db_engine) == EXPECTED_COLUMNS


# ---------------------------------------------------------------------------
# Права роли
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("db_session")
class TestRoleAccess:
    @pytest.mark.parametrize("view", sorted(EXPECTED_COLUMNS))
    def test_each_view_readable(self, db_engine: Engine, view: str) -> None:
        assert _denied(db_engine, f"SELECT * FROM sc.{view} LIMIT 1") is None

    @pytest.mark.parametrize("table", ["users", "agents", "cameras", "weighings", "audit_log"])
    def test_public_tables_denied(self, db_engine: Engine, table: str) -> None:
        assert _denied(db_engine, f"SELECT * FROM public.{table} LIMIT 1") == (
            INSUFFICIENT_PRIVILEGE
        )

    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO sc.sites (code, name) VALUES ('x', 'x')",
            "UPDATE sc.scales SET name = 'x'",
            "DELETE FROM sc.weighings",
            "INSERT INTO public.sites (code, name) VALUES ('x', 'x')",
            "UPDATE public.users SET full_name = 'x'",
            "DELETE FROM public.audit_log",
            "CREATE TABLE sc.x (id int)",
            "CREATE TABLE public.x (id int)",
            "CREATE TEMP TABLE x (id int)",
            "CREATE VIEW sc.v AS SELECT 1",
            "CREATE SCHEMA x",
            # побочные эффекты функций, открытых PUBLIC (ревью 30.11.2026):
            # блокировка реестра тар остановила бы запись тарирований центра
            "SELECT pg_advisory_lock(20261020)",
            "SELECT pg_advisory_xact_lock(1)",
            "SELECT pg_try_advisory_lock(1, 2)",
            "SELECT pg_advisory_lock_shared(1)",
            "SELECT lo_create(0)",
            "SELECT lo_creat(-1)",
            "SELECT lo_from_bytea(0, 'abc'::bytea)",
            "SELECT pg_logical_emit_message(true, 'sc', 'x')",
        ],
    )
    def test_writes_and_create_denied(self, db_engine: Engine, sql: str) -> None:
        assert _denied(db_engine, sql) == INSUFFICIENT_PRIVILEGE

    def test_lifting_read_only_does_not_allow_writes(self, db_engine: Engine) -> None:
        """«Только чтение» роль снять может, но прав на запись у неё нет и так."""
        setup = (
            "SET default_transaction_read_only = off",
            "SET transaction_read_only = off",
        )
        for sql in (
            "INSERT INTO sc.sites (code, name) VALUES ('x', 'x')",
            "INSERT INTO public.sites (code, name) VALUES ('x', 'x')",
            "SELECT lo_from_bytea(0, 'abc'::bytea)",
        ):
            assert _denied(db_engine, sql, setup=setup) == INSUFFICIENT_PRIVILEGE

    def test_center_role_keeps_locks(self, db_engine: Engine) -> None:
        """Отзыв у PUBLIC не задевает роль центра: её блокировки реестра тар
        (repo._TARE_CHANGES_LOCK_KEY) работают."""
        with db_engine.begin() as conn:
            assert conn.execute(text("SELECT pg_try_advisory_xact_lock(20261020)")).scalar()

    def test_real_login(self, db_url: URL, db_engine: Engine) -> None:
        """Вход по паролю: настройки роли действуют, sc читается, public и
        запись — отказ."""
        password = secrets.token_urlsafe(24)  # [A-Za-z0-9_-]: безопасно в литерале
        with db_engine.begin() as conn:
            conn.execute(text(f"ALTER ROLE {ROLE} PASSWORD '{password}'"))
        engine = create_engine(db_url.set(username=ROLE, password=password), poolclass=NullPool)
        try:
            with engine.connect() as conn:
                assert conn.execute(text("SHOW default_transaction_read_only")).scalar() == "on"
                assert conn.execute(text("SHOW statement_timeout")).scalar() == "1min"
                assert conn.execute(text("SHOW lock_timeout")).scalar() == "5s"
                assert conn.execute(text("SELECT version FROM sc.contract")).scalar() == "1.0"
            with pytest.raises(DBAPIError) as denied, engine.connect() as conn:
                conn.execute(text("SELECT 1 FROM public.users"))
            assert _sqlstate(denied.value) == INSUFFICIENT_PRIVILEGE
            with pytest.raises(DBAPIError) as write, engine.connect() as conn:
                conn.execute(text("INSERT INTO sc.sites (code, name) VALUES ('x', 'x')"))
            assert _sqlstate(write.value) in {READ_ONLY_TRANSACTION, INSUFFICIENT_PRIVILEGE}
        finally:
            engine.dispose()
            with db_engine.begin() as conn:
                conn.execute(text(f"ALTER ROLE {ROLE} PASSWORD NULL"))


# ---------------------------------------------------------------------------
# Содержимое витрины
# ---------------------------------------------------------------------------


def _audit(session: Session, at: datetime, action: str, details: dict[str, Any]) -> None:
    session.add(AuditLog(actor="ais:test", action=action, at=at, details=details))


class TestAisCommands:
    PERIOD = reports.Period(date(2026, 11, 1), date(2026, 11, 10))
    INSIDE = datetime(2026, 11, 5, 6, 0, tzinfo=UTC)
    OUTSIDE = datetime(2026, 11, 20, 6, 0, tzinfo=UTC)

    def _seed(self, session: Session) -> tuple[int, int]:
        _, legacy, plain = _graph(session)
        v1_req = {"ip_address": "10.77.1.10", "port": 2020, "autoscale": 1}
        rows: list[tuple[datetime, str, dict[str, Any]]] = [
            # v2 по scale_id: отказы и успех
            (self.INSIDE, "weigh_request_v2", {"scale_id": plain, "code": "ERR_CAMERA"}),
            (self.INSIDE, "weigh_request_v2", {"scale_id": plain, "code": "ERR_CAMERA"}),
            (self.INSIDE, "weigh_request_v2", {"scale_id": plain, "code": "ERR_UNSTABLE"}),
            (self.INSIDE, "weigh_request_v2", {"scale_id": plain, "code": "OK"}),
            # scale_id строкой с ведущим нулём — как int() в отчёте
            (self.INSIDE, "weigh_request_v2", {"scale_id": f"0{plain}", "code": "ERR_BUSY"}),
            # несуществующие весы и огромное число: NULL, без ошибки приведения
            (self.INSIDE, "weigh_request_v2", {"scale_id": 99999, "code": "ERR_CAMERA"}),
            (
                self.INSIDE,
                "weigh_request_v2",
                {"scale_id": "9" * 30, "code": "ERR_CAMERA", "request": v1_req},
            ),
            # v1 по legacy-маршруту (порт не участвует), autoscale числом и строкой
            (self.INSIDE, "weigh_request_v1", {"request": v1_req, "code": "ERR_AGENT_OFFLINE"}),
            (
                self.INSIDE,
                "weigh_request_v1",
                {"request": {**v1_req, "port": 1, "autoscale": "1"}, "code": "ERR_AGENT_OFFLINE"},
            ),
            (self.INSIDE, "weigh_request_v1", {"request": v1_req, "code": "OK"}),
            # v1: чужой адрес, мусорный autoscale, пустой адрес — весы не определены
            (
                self.INSIDE,
                "weigh_request_v1",
                {"request": {**v1_req, "ip_address": "10.0.0.1"}, "code": "ERR_INTERNAL"},
            ),
            (
                self.INSIDE,
                "weigh_request_v1",
                {"request": {**v1_req, "autoscale": "x"}, "code": "ERR_INTERNAL"},
            ),
            (
                self.INSIDE,
                "weigh_request_v1",
                {"request": {**v1_req, "ip_address": ""}, "code": "ERR_INTERNAL"},
            ),
            # без кода — отчёт пропускает
            (self.INSIDE, "weigh_request_v2", {"scale_id": plain}),
            # вне периода
            (self.OUTSIDE, "weigh_request_v2", {"scale_id": plain, "code": "ERR_CAMERA"}),
            # другое действие — не команда АИС
            (self.INSIDE, "panel_login", {"scale_id": plain, "code": "ERR_CAMERA"}),
        ]
        for at, action, details in rows:
            _audit(session, at, action, details)
        session.commit()
        return legacy, plain

    def test_refusals_match_report(self, db_session: Session) -> None:
        legacy, plain = self._seed(db_session)
        view_rows = db_session.execute(
            text(
                "SELECT scale_id, code, count(*) FROM sc.ais_commands "
                "WHERE code <> 'OK' AND scale_id IS NOT NULL AND at >= :s AND at < :e "
                "GROUP BY scale_id, code"
            ),
            {"s": self.PERIOD.start, "e": self.PERIOD.end},
        ).all()
        from_view: dict[int, dict[str, int]] = defaultdict(dict)
        for scale_id, code, count in view_rows:
            from_view[int(scale_id)][str(code)] = int(count)
        expected = reports.refusals_by_scale(db_session, self.PERIOD)
        assert dict(from_view) == expected
        # и сам ожидаемый результат — тот, что задуман посевом
        assert expected == {
            plain: {"ERR_CAMERA": 2, "ERR_UNSTABLE": 1, "ERR_BUSY": 1},
            legacy: {"ERR_AGENT_OFFLINE": 2},
        }

    def test_all_commands_present(self, db_session: Session) -> None:
        """В представлении все команды v1/v2 (и OK), прочие действия — нет."""
        self._seed(db_session)
        actions = db_session.execute(
            text("SELECT action, count(*) FROM sc.ais_commands GROUP BY action")
        ).all()
        assert {str(a): int(n) for a, n in actions} == {
            "weigh_request_v2": 9,
            "weigh_request_v1": 6,
        }
        ok = db_session.execute(
            text("SELECT count(*) FROM sc.ais_commands WHERE code = 'OK'")
        ).scalar_one()
        assert ok == 2


class TestWeighingsAndEvents:
    def test_storno_reason_only_on_storno_rows(self, db_session: Session) -> None:
        _, scale_id, _ = _graph(db_session)
        original = _make_weighing(scale_id, message="тара не меньше брутто")
        plain = _make_weighing(scale_id, message="примечание без сторно")
        db_session.add_all([original, plain])
        db_session.flush()
        storno = _make_weighing(scale_id, storno_of=original.id, message="ошибочный номер ТС")
        db_session.add(storno)
        db_session.commit()
        rows = {
            int(wid): reason
            for wid, reason in db_session.execute(
                text("SELECT id, storno_reason FROM sc.weighings")
            ).all()
        }
        assert rows == {original.id: None, plain.id: None, storno.id: "ошибочный номер ТС"}

    def test_imported_and_storno_rows_are_not_filtered(self, db_session: Session) -> None:
        """Отбор — на стороне Ситуационного центра: витрина отдаёт всё."""
        from shared.enums import WeighingSource

        _, scale_id, _ = _graph(db_session)
        imported = _make_weighing(
            scale_id, operation=Operation.TARING, source=WeighingSource.IMPORTED
        )
        failed = _make_weighing(scale_id, code=ErrorCode.ERR_CAMERA)
        db_session.add_all([imported, failed])
        db_session.commit()
        sources = db_session.execute(
            text("SELECT source, code FROM sc.weighings ORDER BY id")
        ).all()
        assert [tuple(r) for r in sources] == [("imported", "OK"), ("ais", "ERR_CAMERA")]

    def test_events_have_error_flag_without_text(self, db_session: Session) -> None:
        _, scale_id, _ = _graph(db_session)
        weighing = _make_weighing(scale_id)
        db_session.add(weighing)
        db_session.flush()
        db_session.add_all(
            [
                WeighingEvent(
                    weighing_id=weighing.id, event_type="weighing.completed", last_error="boom"
                ),
                WeighingEvent(weighing_id=weighing.id, event_type="weighing.completed"),
                CustomsEvent(
                    weighing_id=weighing.id, event_type="weighing.completed", last_error="x"
                ),
            ]
        )
        db_session.commit()
        flags = db_session.execute(
            text("SELECT has_error FROM sc.weighing_events ORDER BY id")
        ).scalars()
        assert list(flags) == [True, False]
        customs = db_session.execute(text("SELECT has_error FROM sc.customs_events")).scalars()
        assert list(customs) == [True]

    def test_reference_views_carry_rows(self, db_session: Session) -> None:
        """Справочники и служебные журналы витрины видят строки таблиц."""
        _, scale_id, _ = _graph(db_session)
        weighing = _make_weighing(scale_id, operation=Operation.TARING)
        db_session.add(weighing)
        db_session.flush()
        db_session.add_all(
            [
                Agent(scale_id=scale_id, token_hash="h" * 64),
                MonitoringEvent(
                    scale_id=scale_id,
                    kind="offline",
                    severity=MonitoringSeverity.DANGER,
                    message="секретный текст",
                ),
                TareRegistry(
                    vehicle_number="01KG123ABC",
                    weighing_id=weighing.id,
                    tare_value=14000.0,
                    tared_at=datetime(2026, 11, 1, tzinfo=UTC),
                ),
            ]
        )
        db_session.commit()
        counts = {
            view: db_session.execute(text(f"SELECT count(*) FROM sc.{view}")).scalar_one()
            for view in ("sites", "scales", "agents", "monitoring_events", "tare_registry")
        }
        assert counts == {
            "sites": 1,
            "scales": 2,
            "agents": 1,
            "monitoring_events": 1,
            "tare_registry": 1,
        }
        assert (
            db_session.execute(text("SELECT trailer_number FROM sc.tare_registry")).scalar() == ""
        )


# ---------------------------------------------------------------------------
# Пароль роли из файла секрета (tools/set_role_password.py)
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("db_session")
class TestSetRolePassword:
    def test_sets_scram_password_and_login_works(self, db_url: URL, db_engine: Engine) -> None:
        from tools.set_role_password import libpq_dsn, set_role_password

        password = secrets.token_urlsafe(24)
        dsn = libpq_dsn(db_url.render_as_string(hide_password=False))
        try:
            set_role_password(dsn, ROLE, password)
            with db_engine.connect() as conn:
                stored = conn.execute(
                    text("SELECT rolpassword FROM pg_authid WHERE rolname = :r"), {"r": ROLE}
                ).scalar_one()
            assert stored.startswith("SCRAM-SHA-256$")
            assert password not in stored
            engine = create_engine(db_url.set(username=ROLE, password=password), poolclass=NullPool)
            try:
                with engine.connect() as conn:
                    assert conn.execute(text("SELECT version FROM sc.contract")).scalar() == "1.0"
            finally:
                engine.dispose()
        finally:
            with db_engine.begin() as conn:
                conn.execute(text(f"ALTER ROLE {ROLE} PASSWORD NULL"))

    @pytest.mark.parametrize(
        ("role", "password"),
        [
            ("situation_center", "short"),
            ("situation_center", " " + "x" * 30),
            ("Robert'); DROP TABLE users;--", "x" * 30),
            ("no_such_role_s4t2", "x" * 30),
        ],
    )
    def test_rejects_bad_input(self, db_url: URL, role: str, password: str) -> None:
        from tools.set_role_password import PasswordError, libpq_dsn, set_role_password

        dsn = libpq_dsn(db_url.render_as_string(hide_password=False))
        with pytest.raises(PasswordError):
            set_role_password(dsn, role, password)

    def test_libpq_dsn(self) -> None:
        from tools.set_role_password import libpq_dsn

        assert libpq_dsn("postgresql+psycopg://ves:p@postgres:5432/ves") == (
            "postgresql://ves:p@postgres:5432/ves"
        )
