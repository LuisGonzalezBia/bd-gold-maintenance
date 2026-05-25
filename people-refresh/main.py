"""
Orquestador genérico de ETL — copy-paste this file unchanged into your
new ETL folder. Handles retries, logging and exit codes. Put the actual
ETL logic in src/process.py.

The contract with src/process.py:
- It exposes a function `process_data() -> dict`.
- On success returns `{"status": "OK", ...}` with whatever counters/metadata
  make sense for the ETL (e.g. inserted_records, total_records).
- On failure either raises an exception OR returns `{"status": "ERROR",
  "error": "<message>"}`. Both are treated equivalently by the retry loop.
- It is also responsible for declaring which env vars it needs by
  exposing `REQUIRED_ENV: list[str]` (validated before the first attempt).
"""

import json
import os
import sys
import time
import traceback
from datetime import datetime

from src.process import process_data, REQUIRED_ENV

# ─── Configuración del orquestador ────────────────────────────────────
MAX_RETRIES = int(os.getenv("ETL_MAX_RETRIES", "3"))
RETRY_DELAY = int(os.getenv("ETL_RETRY_DELAY", "30"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
VERBOSE_LOGGING = LOG_LEVEL in ["DEBUG", "VERBOSE"]


# ─── Logging ──────────────────────────────────────────────────────────
def log_debug(message: str) -> None:
    if VERBOSE_LOGGING:
        print(message)


def log_info(message: str) -> None:
    if LOG_LEVEL in ["DEBUG", "VERBOSE", "INFO"]:
        print(message)


def log_warning(message: str) -> None:
    print(message)


def log_error(message: str) -> None:
    print(message)


# ─── Validación de entorno ────────────────────────────────────────────
def validate_env() -> None:
    """Validates that every env var declared by process.py is set."""
    missing = [v for v in REQUIRED_ENV if not os.getenv(v)]
    if missing:
        raise EnvironmentError(
            f"❌ Variables de entorno faltantes: {', '.join(missing)}"
        )


# ─── Ejecución principal ──────────────────────────────────────────────
def run_etl_cron() -> dict:
    """Outer loop with retries. Exits non-zero on terminal failure."""
    start_time = time.time()

    try:
        log_info("🚀 === INICIANDO ETL CRON JOB ===")
        log_info(f"⏰ {datetime.now().isoformat()}")
        log_debug(f"📊 Log level: {LOG_LEVEL}")

        validate_env()

        last_error = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                log_info(f"🎯 Intento {attempt}/{MAX_RETRIES}")
                result = process_data()

                if result is None:
                    raise RuntimeError("process_data() retornó None")
                if not isinstance(result, dict):
                    raise RuntimeError(
                        f"process_data() retornó tipo inesperado: {type(result)}"
                    )
                if result.get("status") == "ERROR":
                    raise RuntimeError(result.get("error", "Error sin detalle"))

                execution_time = time.time() - start_time
                result.update(
                    {
                        "cron_job": True,
                        "attempt": attempt,
                        "max_attempts": MAX_RETRIES,
                        "total_execution_time": round(execution_time, 2),
                        "timestamp": datetime.now().isoformat(),
                    }
                )

                log_info("")
                log_info(f"✅ === ETL EXITOSA EN INTENTO {attempt} ===")
                log_info(f"⏱️  Duración total: {execution_time:.2f}s")
                return result

            except Exception as e:
                last_error = str(e)
                log_error(f"❌ Error en intento {attempt}: {last_error}")
                log_debug(f"🔍 Traceback: {traceback.format_exc()}")

                if attempt == MAX_RETRIES:
                    log_error(f"💥 Se agotaron los {MAX_RETRIES} intentos")
                    break

                log_info(f"⏳ Esperando {RETRY_DELAY}s…")
                time.sleep(RETRY_DELAY)

        execution_time = time.time() - start_time
        log_error("")
        log_error(f"💥 === ETL FALLÓ DESPUÉS DE {MAX_RETRIES} INTENTOS ===")
        log_error(f"🔍 Error final: {last_error}")
        log_error(f"⏱️  Tiempo total: {execution_time:.2f}s")
        sys.exit(1)

    except SystemExit:
        raise
    except Exception as e:
        execution_time = time.time() - start_time
        log_error("")
        log_error("💥 === ERROR CRÍTICO ===")
        log_error(f"❌ {str(e)}")
        log_debug(f"🔍 Traceback: {traceback.format_exc()}")
        log_error(f"⏱️  Tiempo hasta el error: {execution_time:.2f}s")
        sys.exit(1)


# ─── Compatibilidad AWS Lambda (futuro) ───────────────────────────────
def lambda_handler(event, context):
    """Wrapper para AWS Lambda si más adelante se migra a runtime nativo."""
    return run_etl_cron()


# ─── Entry point ──────────────────────────────────────────────────────
if __name__ == "__main__":
    log_info("=" * 60)
    log_info("  === GOLD-ORCHESTRATOR ETL ===")
    log_info("=" * 60)

    try:
        result = run_etl_cron()
        log_info("")
        log_info("🎉 === EJECUCIÓN COMPLETADA ===")
        log_info(f"📋 Resultado: {json.dumps(result, indent=2, default=str)}")
        sys.exit(0)
    except SystemExit:
        pass
    except Exception as e:  # pragma: no cover
        log_error(f"💥 Error inesperado en main: {str(e)}")
        log_debug(f"Traceback: {traceback.format_exc()}")
        sys.exit(1)
