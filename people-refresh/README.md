# people-refresh

ETL diaria que mantiene **el inventario y los cierres mensuales de People**
sincronizados desde la integración Buk de Paola (Supabase Edge Functions)
hacia las tablas `people.employees_buk` y `people.monthly_close` en
`prod-bia-gold`.

## Por qué existe

Antes el snapshot de empleados se cargaba **manualmente** desde una hoja
de Google que Talento mantenía. Eso era frágil — desfasaba con la
realidad y dependía de que alguien recordara actualizarla.

Buk ahora expone los datos en tiempo real vía dos endpoints. Esta ETL
los baja y los pone en gold de forma idempotente para que
`bia-growth-status-back` los consuma sin acoplarse a la fuente.

## Estrategia incremental

Los dos endpoints devuelven **payloads completos** (no soportan filtros
incrementales del lado server). Para evitar reescribir filas que no
cambiaron, cada fila lleva un `record_hash` SHA-256 sobre el subset de
campos relevantes. La ETL:

1. Calcula el hash de cada fila entrante.
2. Comparara contra el hash almacenado.
3. **Solo hace `INSERT … ON CONFLICT DO UPDATE` cuando el hash difiere.**
   Filas iguales no se tocan — `updated_at` queda estable.
4. Empleados que existían en gold y **desaparecen** de la respuesta →
   `status = 'inactive'` (soft delete, idempotente: vuelven si reaparecen).

Cada corrida actualiza una marca de agua en `gold_etl.sync_watermarks`
con stats (registros vistos / cambiados / duración / metadata).

## Endpoints upstream

| Endpoint | Frecuencia | Qué trae |
|---|---|---|
| `employees-viewer` | cada corrida (1×/día) | Lista completa de empleados activos: id, full_name, picture, email, gender, región, antigüedad, current_job (rol/área/contrato). ~147 filas. |
| `monthly-close?month=N&year=N` | mes actual + 1 mes atrás | Snapshot agregado: headcount, total_cost_cop/usd, TRM, exits, tipificación (c_level/senior_management/direct_op/direct_support/contractors/board), women breakdowns, leadership, payroll forecast (open_vacancies + detalle), by_area, by_level. |

El lookback de meses se configura con
`MONTHLY_CLOSE_LOOKBACK_MONTHS` (default `1`) para capturar correcciones
tardías de Paola sobre meses ya cerrados.

## Variables de entorno

| Variable | Default | Notas |
|---|---|---|
| `DB_HOST` | — | `prod-bia-gold` host |
| `DB_PORT` | `5432` | |
| `DB_NAME` | — | Típicamente `bia-gold` |
| `DB_USER` | — | Necesita `INSERT/UPDATE` en `people.*` y `gold_etl.*` |
| `DB_PASSWORD` | — | Inyectar desde Parameter Store / Secrets |
| `PGSSLMODE` | `require` | |
| `BUK_EMPLOYEES_VIEWER_URL` | — | `https://<project>.supabase.co/functions/v1/employees-viewer` |
| `BUK_MONTHLY_CLOSE_URL` | — | `https://<project>.supabase.co/functions/v1/monthly-close` |
| `BUK_API_KEY` | — | API key viewer (read-only). Pasa como header `x-api-key` |
| `MONTHLY_CLOSE_LOOKBACK_MONTHS` | `1` | Cuántos meses hacia atrás reprocesar |
| `HTTP_TIMEOUT_SECONDS` | `30` | Timeout de cada request HTTP |
| `ETL_MAX_RETRIES` | `3` | Reintentos en caso de error (orquestador) |
| `ETL_RETRY_DELAY` | `30` | Segundos entre reintentos |
| `LOG_LEVEL` | `INFO` | `DEBUG`/`VERBOSE`/`INFO`/`WARNING`/`ERROR` |

## Cómo correr localmente

```bash
cp .env.example .env      # rellenar con credenciales de dev
docker build -t people-refresh -f people-refresh/Dockerfile .
docker run --rm --env-file .env people-refresh
```

## Schedule en AWS

ECS Scheduled Task, cron `0 7 * * *` (07:00 Bogotá → 12:00 UTC): corre
una vez al día por la mañana, justo antes de los standups en los que
Talento/managers consultan el inventario.

## Salud post-corrida

```sql
SELECT *
FROM gold_etl.sync_watermarks
WHERE etl_name = 'people-refresh'
ORDER BY last_run_started_at DESC
LIMIT 1;
```

`last_run_status = 'OK'` y `last_run_finished_at` reciente = sano.
