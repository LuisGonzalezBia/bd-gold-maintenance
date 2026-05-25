"""
people-refresh — ETL incremental que mantiene el inventario y los cierres
mensuales de People sincronizados desde la integración Buk de Paola.

Fuentes (Supabase Edge Functions):
    1. GET <BUK_EMPLOYEES_VIEWER_URL>
       → lista completa de empleados activos (id, full_name, picture, role,
         current_job, region, gender, antiguedad, ...). NO soporta filtros
         incrementales — devuelve la nómina entera cada vez.
    2. GET <BUK_MONTHLY_CLOSE_URL>?month=N&year=N
       → cierre mensual con headcount totals, tipificación
         (c_level/senior_management/direct_op/direct_support/contractors/board),
         leadership, payroll forecast, by_area, by_level.

Destinos en `prod-bia-gold`:
    - gold_etl.sync_watermarks               (estado de la ETL)
    - people.employees_buk                   (roster, una fila por empleado)
    - people.monthly_close                   (snapshot por mes, una fila por
                                              (year, month))

Estrategia incremental:
    - Cada fila lleva un `record_hash` SHA-256 sobre el subset de campos que
      importan. Comparamos vs DB; sólo INSERT/UPDATE cuando hash difiere.
      Filas que ya están iguales NO se tocan (preserva `updated_at`).
    - Empleados que existían y desaparecen de la respuesta → marcamos
      `status = 'inactive'` (soft delete, idempotente: si reaparecen
      mañana vuelven a 'active').
    - Monthly-close se sincroniza para el mes en curso + un mes previo
      (env `MONTHLY_CLOSE_LOOKBACK_MONTHS`, default 1) para capturar
      correcciones tardías.
    - Si la fuente falla, NO se actualiza la watermark — el orquestador
      reintenta hasta MAX_RETRIES, y si no, la próxima corrida vuelve a
      intentarlo desde la última marca buena.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras
import requests

# ─── Env vars requeridas por el orquestador ────────────────────────────
REQUIRED_ENV: list[str] = [
    "DB_HOST",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "BUK_EMPLOYEES_VIEWER_URL",
    "BUK_MONTHLY_CLOSE_URL",
    "BUK_API_KEY",
]

ETL_NAME = "people-refresh"
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))


# ─── Entry point ───────────────────────────────────────────────────────
def process_data() -> dict[str, Any]:
    """One ETL run: refresh employees + monthly_close incrementally."""
    started_at = datetime.now(tz=timezone.utc)

    conn = _open_db()
    try:
        with conn:  # outer txn so the whole run rolls back on exception
            employees_stats = _refresh_employees(conn)
            monthly_close_stats = _refresh_monthly_close(conn)
            _write_watermark(
                conn,
                started_at=started_at,
                status="OK",
                seen=employees_stats["seen"] + monthly_close_stats["months_synced"],
                changed=employees_stats["changed"]
                + monthly_close_stats["months_upserted"],
                metadata={
                    "employees": employees_stats,
                    "monthly_close": monthly_close_stats,
                },
            )
    finally:
        conn.close()

    return {
        "status": "OK",
        "employees_seen": employees_stats["seen"],
        "employees_changed": employees_stats["changed"],
        "employees_deactivated": employees_stats["deactivated"],
        "monthly_close_months_upserted": monthly_close_stats["months_upserted"],
    }


# ─── Employees: hash-based upsert + soft delete ────────────────────────
# Fields included in the row hash. If any of these change in the upstream
# JSON, the row is rewritten. Order matters for hash stability.
EMPLOYEE_HASHED_FIELDS = [
    "full_name",
    "picture_url",
    "document_type",
    "email",
    "gender",
    "region",
    "status",
    "active_since",
    "antiguedad_meses",
    "antiguedad_texto",
    "company_id",
    "current_job_id",
    "area_id",
    "role_id",
    "role_code",
    "role_name",
    "type_of_contract",
    "start_date",
    "end_date",
    "periodicity",
    "working_schedule_type",
    "risk_type",
    "regular_hours",
    "manager_name",
]


def _refresh_employees(conn) -> dict[str, int]:
    """Fetch employees-viewer, upsert into people.employees_buk by hash."""
    payload = _fetch_json(
        os.environ["BUK_EMPLOYEES_VIEWER_URL"],
        api_key=os.environ["BUK_API_KEY"],
    )
    raw_rows = payload.get("data", []) or []

    rows = [_normalize_employee(r) for r in raw_rows if r.get("id") is not None]

    # Existing snapshot keyed by id.
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, record_hash FROM people.employees_buk "
            "WHERE status <> 'deleted'"
        )
        existing = {row[0]: row[1] for row in cur.fetchall()}

    seen_ids: set[int] = set()
    changed = 0
    inserted = 0

    with conn.cursor() as cur:
        for row in rows:
            seen_ids.add(row["id"])
            new_hash = _employee_hash(row)
            prev_hash = existing.get(row["id"])
            if prev_hash == new_hash:
                # No-op: skip the write so updated_at stays stable.
                continue

            cur.execute(_EMPLOYEE_UPSERT_SQL, {**row, "record_hash": new_hash})
            if prev_hash is None:
                inserted += 1
            else:
                changed += 1

        # Soft-delete: employees that vanished from the source go inactive.
        # If they reappear tomorrow the upsert above flips them back to
        # whatever status the source sends — idempotent.
        if seen_ids:
            cur.execute(
                """
                UPDATE people.employees_buk
                   SET status = 'inactive',
                       updated_at = NOW()
                 WHERE id NOT IN %s
                   AND status <> 'inactive'
                """,
                (tuple(seen_ids),),
            )
            deactivated = cur.rowcount
        else:
            deactivated = 0

    return {
        "seen": len(rows),
        "inserted": inserted,
        "changed": changed,
        "deactivated": deactivated,
    }


_EMPLOYEE_UPSERT_SQL = """
INSERT INTO people.employees_buk (
    id, full_name, picture_url, document_type, email, gender, region,
    status, active_since, antiguedad_meses, antiguedad_texto,
    company_id, current_job_id, area_id, role_id, role_code, role_name,
    type_of_contract, start_date, end_date, periodicity,
    working_schedule_type, risk_type, regular_hours, manager_name,
    record_hash, synced_at, created_at, updated_at
) VALUES (
    %(id)s, %(full_name)s, %(picture_url)s, %(document_type)s, %(email)s,
    %(gender)s, %(region)s, %(status)s, %(active_since)s,
    %(antiguedad_meses)s, %(antiguedad_texto)s, %(company_id)s,
    %(current_job_id)s, %(area_id)s, %(role_id)s, %(role_code)s,
    %(role_name)s, %(type_of_contract)s, %(start_date)s, %(end_date)s,
    %(periodicity)s, %(working_schedule_type)s, %(risk_type)s,
    %(regular_hours)s, %(manager_name)s,
    %(record_hash)s, NOW(), NOW(), NOW()
)
ON CONFLICT (id) DO UPDATE SET
    full_name              = EXCLUDED.full_name,
    picture_url            = EXCLUDED.picture_url,
    document_type          = EXCLUDED.document_type,
    email                  = EXCLUDED.email,
    gender                 = EXCLUDED.gender,
    region                 = EXCLUDED.region,
    status                 = EXCLUDED.status,
    active_since           = EXCLUDED.active_since,
    antiguedad_meses       = EXCLUDED.antiguedad_meses,
    antiguedad_texto       = EXCLUDED.antiguedad_texto,
    company_id             = EXCLUDED.company_id,
    current_job_id         = EXCLUDED.current_job_id,
    area_id                = EXCLUDED.area_id,
    role_id                = EXCLUDED.role_id,
    role_code              = EXCLUDED.role_code,
    role_name              = EXCLUDED.role_name,
    type_of_contract       = EXCLUDED.type_of_contract,
    start_date             = EXCLUDED.start_date,
    end_date               = EXCLUDED.end_date,
    periodicity            = EXCLUDED.periodicity,
    working_schedule_type  = EXCLUDED.working_schedule_type,
    risk_type              = EXCLUDED.risk_type,
    regular_hours          = EXCLUDED.regular_hours,
    manager_name           = EXCLUDED.manager_name,
    record_hash            = EXCLUDED.record_hash,
    synced_at              = NOW(),
    updated_at             = NOW()
WHERE people.employees_buk.record_hash IS DISTINCT FROM EXCLUDED.record_hash
"""


def _normalize_employee(raw: dict[str, Any]) -> dict[str, Any]:
    """Flatten the upstream JSON into the row shape expected by the SQL."""
    job = raw.get("current_job") or {}
    role = job.get("role") or {}
    return {
        "id": int(raw["id"]),
        "full_name": _str(raw.get("full_name")),
        "picture_url": _str(raw.get("picture_url")),
        "document_type": _str(raw.get("document_type")),
        "email": _str(raw.get("email")),
        "gender": _str(raw.get("gender")),
        "region": _str(raw.get("region")),
        "status": _str(raw.get("status"), default="activo"),
        "active_since": _date(raw.get("active_since")),
        "antiguedad_meses": _int(raw.get("antiguedad_meses")),
        "antiguedad_texto": _str(raw.get("antiguedad_texto")),
        "company_id": _int(job.get("company_id")),
        "current_job_id": _int(job.get("id")),
        "area_id": _int(job.get("area_id")),
        "role_id": _int(job.get("role_id")),
        "role_code": _str(role.get("code")),
        "role_name": _str(role.get("name")),
        "type_of_contract": _str(job.get("type_of_contract")),
        "start_date": _date(job.get("start_date")),
        "end_date": _date(job.get("end_date")),
        "periodicity": _str(job.get("periodicity")),
        "working_schedule_type": _str(job.get("working_schedule_type")),
        "risk_type": _str(job.get("risk_type")),
        "regular_hours": _int(job.get("regular_hours")),
        # Manager_name is intentionally empty until Buk populates boss_id /
        # supervisor_resolved upstream. Documented in the schema DDL.
        "manager_name": "",
    }


def _employee_hash(row: dict[str, Any]) -> str:
    """SHA-256 of the canonical JSON of the hashed-fields subset."""
    canonical = {k: _hashable(row.get(k)) for k in EMPLOYEE_HASHED_FIELDS}
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _hashable(v: Any) -> Any:
    """Convert dates to ISO strings so the JSON serializer doesn't choke."""
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    return v


# ─── Monthly-close: lookback + UPSERT per (year, month) ────────────────
def _refresh_monthly_close(conn) -> dict[str, int]:
    """Sync the current month + N previous months (env-configurable)."""
    lookback = int(os.getenv("MONTHLY_CLOSE_LOOKBACK_MONTHS", "1"))
    months = _months_to_sync(datetime.now(tz=timezone.utc).date(), lookback)

    months_synced = 0
    months_upserted = 0

    for year, month in months:
        months_synced += 1
        payload = _fetch_json(
            os.environ["BUK_MONTHLY_CLOSE_URL"],
            api_key=os.environ["BUK_API_KEY"],
            params={"month": month, "year": year},
        )
        # The endpoint may return empty/null for future months — skip
        # silently so we don't write garbage rows.
        if not payload.get("headcount_metrics"):
            continue

        row = _normalize_monthly_close(payload, year=year, month=month)
        new_hash = _monthly_close_hash(row)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT record_hash FROM people.monthly_close "
                "WHERE year = %s AND month = %s",
                (year, month),
            )
            existing = cur.fetchone()
            if existing and existing[0] == new_hash:
                # No change — skip the write to preserve updated_at.
                continue

            cur.execute(_MONTHLY_CLOSE_UPSERT_SQL, {**row, "record_hash": new_hash})
            months_upserted += 1

    return {
        "months_synced": months_synced,
        "months_upserted": months_upserted,
    }


_MONTHLY_CLOSE_UPSERT_SQL = """
INSERT INTO people.monthly_close (
    year, month, trm, generated_at,
    headcount, total_cost_cop, total_cost_usd, exits, exits_cost_cop,
    c_level, senior_management, direct_op, direct_support, contractors, board,
    women, women_pct, c_level_women, senior_management_women,
    total_leaders, women_leaders, men_leaders, leader_women_pct,
    open_vacancies, incremental_cost_cop, projected_headcount,
    by_area, by_level, open_vacancies_detail,
    record_hash, synced_at, created_at, updated_at
) VALUES (
    %(year)s, %(month)s, %(trm)s, %(generated_at)s,
    %(headcount)s, %(total_cost_cop)s, %(total_cost_usd)s, %(exits)s,
    %(exits_cost_cop)s,
    %(c_level)s, %(senior_management)s, %(direct_op)s, %(direct_support)s,
    %(contractors)s, %(board)s,
    %(women)s, %(women_pct)s, %(c_level_women)s, %(senior_management_women)s,
    %(total_leaders)s, %(women_leaders)s, %(men_leaders)s, %(leader_women_pct)s,
    %(open_vacancies)s, %(incremental_cost_cop)s, %(projected_headcount)s,
    %(by_area)s::jsonb, %(by_level)s::jsonb, %(open_vacancies_detail)s::jsonb,
    %(record_hash)s, NOW(), NOW(), NOW()
)
ON CONFLICT (year, month) DO UPDATE SET
    trm                       = EXCLUDED.trm,
    generated_at              = EXCLUDED.generated_at,
    headcount                 = EXCLUDED.headcount,
    total_cost_cop            = EXCLUDED.total_cost_cop,
    total_cost_usd            = EXCLUDED.total_cost_usd,
    exits                     = EXCLUDED.exits,
    exits_cost_cop            = EXCLUDED.exits_cost_cop,
    c_level                   = EXCLUDED.c_level,
    senior_management         = EXCLUDED.senior_management,
    direct_op                 = EXCLUDED.direct_op,
    direct_support            = EXCLUDED.direct_support,
    contractors               = EXCLUDED.contractors,
    board                     = EXCLUDED.board,
    women                     = EXCLUDED.women,
    women_pct                 = EXCLUDED.women_pct,
    c_level_women             = EXCLUDED.c_level_women,
    senior_management_women   = EXCLUDED.senior_management_women,
    total_leaders             = EXCLUDED.total_leaders,
    women_leaders             = EXCLUDED.women_leaders,
    men_leaders               = EXCLUDED.men_leaders,
    leader_women_pct          = EXCLUDED.leader_women_pct,
    open_vacancies            = EXCLUDED.open_vacancies,
    incremental_cost_cop      = EXCLUDED.incremental_cost_cop,
    projected_headcount       = EXCLUDED.projected_headcount,
    by_area                   = EXCLUDED.by_area,
    by_level                  = EXCLUDED.by_level,
    open_vacancies_detail     = EXCLUDED.open_vacancies_detail,
    record_hash               = EXCLUDED.record_hash,
    synced_at                 = NOW(),
    updated_at                = NOW()
WHERE people.monthly_close.record_hash IS DISTINCT FROM EXCLUDED.record_hash
"""


def _normalize_monthly_close(
    payload: dict[str, Any], *, year: int, month: int
) -> dict[str, Any]:
    """Flatten the JSON into the row shape expected by the SQL."""
    summary = payload.get("summary") or {}
    metrics = payload.get("headcount_metrics") or {}
    leadership = payload.get("leadership") or {}
    projection = payload.get("projection") or {}
    return {
        "year": year,
        "month": month,
        "trm": _num(summary.get("trm")),
        "generated_at": _ts(payload.get("generated_at")),
        # summary
        "headcount": _int(summary.get("headcount")),
        "total_cost_cop": _int(summary.get("total_cost_cop")),
        "total_cost_usd": _int(summary.get("total_cost_usd")),
        "exits": _int(summary.get("exits")),
        "exits_cost_cop": _int(summary.get("exits_cost_cop")),
        # headcount_metrics
        "c_level": _int(metrics.get("c_level")),
        "senior_management": _int(metrics.get("senior_management")),
        "direct_op": _int(metrics.get("direct_op")),
        "direct_support": _int(metrics.get("direct_support")),
        "contractors": _int(metrics.get("contractors")),
        "board": _int(metrics.get("board")),
        "women": _int(metrics.get("women")),
        "women_pct": _num(metrics.get("women_pct")),
        "c_level_women": _int(metrics.get("c_level_women")),
        "senior_management_women": _int(metrics.get("senior_management_women")),
        # leadership
        "total_leaders": _int(leadership.get("total_leaders")),
        "women_leaders": _int(leadership.get("women_leaders")),
        "men_leaders": _int(leadership.get("men_leaders")),
        "leader_women_pct": _num(leadership.get("women_pct")),
        # projection
        "open_vacancies": _int(projection.get("open_vacancies")),
        "incremental_cost_cop": _int(projection.get("incremental_cost_cop")),
        "projected_headcount": _int(projection.get("projected_headcount")),
        # arrays as JSONB
        "by_area": json.dumps(payload.get("by_area") or []),
        "by_level": json.dumps(payload.get("by_level") or []),
        "open_vacancies_detail": json.dumps(projection.get("by_vacancy") or []),
    }


def _monthly_close_hash(row: dict[str, Any]) -> str:
    """SHA-256 of all the row's scalar+JSONB fields except audit timestamps."""
    canonical = {
        k: _hashable(v)
        for k, v in row.items()
        if k not in ("synced_at", "created_at", "updated_at")
    }
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _months_to_sync(today: date, lookback: int) -> list[tuple[int, int]]:
    """[(year, month), …] — current month plus N previous months."""
    months: list[tuple[int, int]] = []
    y, m = today.year, today.month
    for _ in range(lookback + 1):
        months.append((y, m))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    return months


# ─── Watermark ─────────────────────────────────────────────────────────
def _write_watermark(
    conn,
    *,
    started_at: datetime,
    status: str,
    seen: int,
    changed: int,
    metadata: dict[str, Any],
) -> None:
    """Record the run outcome so the next run knows what happened."""
    finished_at = datetime.now(tz=timezone.utc)
    duration = (finished_at - started_at).total_seconds()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO gold_etl.sync_watermarks (
                etl_name, last_run_started_at, last_run_finished_at,
                last_run_status, last_run_records_seen,
                last_run_records_changed, last_run_duration_seconds,
                last_error, metadata
            ) VALUES (
                %(etl_name)s, %(started)s, %(finished)s, %(status)s,
                %(seen)s, %(changed)s, %(duration)s, NULL, %(metadata)s::jsonb
            )
            ON CONFLICT (etl_name) DO UPDATE SET
                last_run_started_at        = EXCLUDED.last_run_started_at,
                last_run_finished_at       = EXCLUDED.last_run_finished_at,
                last_run_status            = EXCLUDED.last_run_status,
                last_run_records_seen      = EXCLUDED.last_run_records_seen,
                last_run_records_changed   = EXCLUDED.last_run_records_changed,
                last_run_duration_seconds  = EXCLUDED.last_run_duration_seconds,
                last_error                 = EXCLUDED.last_error,
                metadata                   = EXCLUDED.metadata
            """,
            {
                "etl_name": ETL_NAME,
                "started": started_at,
                "finished": finished_at,
                "status": status,
                "seen": seen,
                "changed": changed,
                "duration": round(duration, 2),
                "metadata": json.dumps(metadata),
            },
        )


# ─── Plumbing helpers ──────────────────────────────────────────────────
def _open_db():
    return psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        sslmode=os.getenv("PGSSLMODE", "require"),
        application_name=ETL_NAME,
    )


def _fetch_json(
    url: str, *, api_key: str, params: dict[str, Any] | None = None
) -> dict[str, Any]:
    resp = requests.get(
        url,
        params=params,
        headers={"x-api-key": api_key, "Accept": "application/json"},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    return resp.json()


def _str(v: Any, default: str = "") -> str:
    if v is None:
        return default
    return str(v).strip()


def _int(v: Any) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _num(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _date(v: Any) -> date | None:
    if not v:
        return None
    try:
        return date.fromisoformat(str(v)[:10])
    except ValueError:
        return None


def _ts(v: Any) -> datetime | None:
    if not v:
        return None
    try:
        # The Supabase function returns ISO 8601 with trailing 'Z'.
        s = str(v).replace("Z", "+00:00")
        return datetime.fromisoformat(s)
    except ValueError:
        return None
