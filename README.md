# bd-gold-maintenance

Monorepo de **jobs programados** que mantienen viva la capa `prod-bia-gold`.
Cada job es un contenedor Docker independiente ejecutado como scheduled task
en AWS — corre, hace su trabajo, termina.

Hoy aloja dos tipos de job:

| Tipo | Qué hace | Cómo se corre |
|---|---|---|
| **Refresh de matviews** (raíz del repo) | `REFRESH MATERIALIZED VIEW [CONCURRENTLY]` sobre vistas de gold via `psql` | `Dockerfile` + `maintenance.sh` (default: `retention.mixpanel_events`; override con `MATERIALIZED_VIEW_NAME`) |
| **ETLs HTTP → tabla regular** | Llama un endpoint externo (Supabase, microservicio, SaaS), parsea JSON y hace UPSERT incremental en gold | Una subcarpeta por ETL (`people-refresh/`, futuras) con su propio Dockerfile y código Python |

> Postgres no puede hacer requests HTTPS contra APIs externas (Supabase Edge
> Functions, SaaS, etc.). Para esos casos vive un proceso Python en una
> subcarpeta del repo. El refresh de matviews tradicional (raíz del repo)
> sigue tal cual con `psql`.

## Estructura

```
bd-gold-maintenance/
├── Dockerfile            ← container de matview refresh (psql)
├── maintenance.sh        ← script de matview refresh (psql)
├── people-refresh/       ← ETL HTTP → people.* (Buk integration)
│   ├── Dockerfile
│   ├── main.py           ← orquestación + retries + logging
│   ├── requirements.txt
│   ├── README.md         ← env vars, schedule, healthcheck
│   ├── .env.example
│   └── src/process.py    ← lógica del ETL
└── <futuro-etl>/         ← se irán agregando más jobs aquí
```

## ETLs HTTP actuales

| ETL | Schedule | Fuente | Tablas destino en gold |
|---|---|---|---|
| `people-refresh` | diario 07:00 Bogotá | Supabase Edge Functions (`employees-viewer` + `monthly-close`) — Buk integration | `people.employees_buk`, `people.monthly_close`, `gold_etl.sync_watermarks` |

Cada ETL tiene su propio README dentro de su carpeta con env vars, schedule,
y healthcheck.

## Crear un ETL nuevo

Copia `people-refresh/` como plantilla y adapta:

```bash
cp -r people-refresh my-new-etl
# Editar my-new-etl/src/process.py con la lógica
# Ajustar my-new-etl/Dockerfile (cambiar paths COPY: people-refresh → my-new-etl)
# Actualizar my-new-etl/requirements.txt si hace falta
```

Después:

1. PR a este repo con la carpeta nueva
2. Build de la imagen Docker (CI o local) y push a ECR
3. Crear scheduled task en AWS con la imagen + sus env vars (Parameter Store)

## Seguridad

Este repositorio puede ser publico. **No versionar credenciales reales.**

- `.env` está en `.gitignore` (no se versiona ni se incluye en la imagen).
- `.env.example` solo como plantilla local.
- En AWS: inyectar credenciales como env vars desde **Parameter Store** o
  **Secrets Manager**, nunca hardcodeadas.
- Las API keys de Supabase usadas por los ETLs son `viewer keys` de
  read-only.

## Job: refresh de matviews (raíz del repo)

> Este es el contenedor original — sigue funcionando igual que antes.

### Variables de entorno soportadas

El script acepta cualquiera de estos formatos:

- `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PGPASSWORD`
- `POSTGRES_HOST_GOLD`, `POSTGRES_PORT_GOLD`, `POSTGRES_DB_GOLD`, `POSTGRES_USER_GOLD`, `POSTGRES_PASSWORD_GOLD`

Opcionalmente:

- `MATERIALIZED_VIEW_NAME` para cambiar la vista a refrescar. Por defecto usa `retention.mixpanel_events`.
- `PGSSLMODE` si tu conexión requiere SSL. Un valor común es `require`.

### Ejecución local

```bash
docker build -t bd-gold-maintenance .
docker run --rm --env-file .env bd-gold-maintenance
```

### Comportamiento

```sql
REFRESH MATERIALIZED VIEW retention.mixpanel_events;
```

Si defines `MATERIALIZED_VIEW_NAME`, usará ese valor en lugar del default.

### Variables recomendadas en AWS

Para el scheduled task, define estas variables en AWS y no en el repo:

- `DB_HOST`
- `DB_PORT`
- `DB_NAME`
- `DB_USER`
- `DB_PGPASSWORD`
- `PGSSLMODE` si aplica
- `MATERIALIZED_VIEW_NAME` solo si quieres cambiar la vista por defecto
