from pathlib import Path

import clickhouse_connect
import psycopg
from clickhouse_connect.driver.client import Client
from dotenv import dotenv_values


def get_pg_connection() -> psycopg.Connection:
    """Открывает подключение к PostgreSQL по настройкам из корневого .env."""
    env_path = Path(__file__).resolve().parents[1] / ".env"
    if not env_path.is_file():
        raise FileNotFoundError("В корне проекта не найден файл .env.")

    settings = dotenv_values(env_path, interpolate=False)
    required = ("PG_HOST", "PG_PORT", "PG_DATABASE", "PG_USER", "PG_PASSWORD")
    missing = [name for name in required if not (settings.get(name) or "").strip()]
    if missing:
        raise ValueError(f"Заполните в .env обязательные параметры: {', '.join(missing)}.")

    return psycopg.connect(
        host=settings["PG_HOST"],
        port=settings["PG_PORT"],
        dbname=settings["PG_DATABASE"],
        user=settings["PG_USER"],
        password=settings["PG_PASSWORD"],
        connect_timeout=5,
    )


def get_ch_client() -> Client:
    """Открывает HTTP-подключение к ClickHouse по настройкам из корневого .env."""
    env_path = Path(__file__).resolve().parents[1] / ".env"
    if not env_path.is_file():
        raise FileNotFoundError("В корне проекта не найден файл .env.")

    settings = dotenv_values(env_path, interpolate=False)
    required = ("CH_HOST", "CH_PORT", "CH_DATABASE", "CH_USER")
    missing = [name for name in required if not (settings.get(name) or "").strip()]
    if missing:
        raise ValueError(f"Заполните в .env обязательные параметры: {', '.join(missing)}.")

    try:
        port = int(settings["CH_PORT"] or "")
    except ValueError:
        raise ValueError("CH_PORT в .env должен быть целым числом.") from None
    if not 1 <= port <= 65535:
        raise ValueError("CH_PORT в .env должен быть от 1 до 65535.")

    return clickhouse_connect.get_client(
        host=settings["CH_HOST"],
        port=port,
        database=settings["CH_DATABASE"],
        username=settings["CH_USER"],
        password=settings.get("CH_PASSWORD") or "",
        connect_timeout=5,
    )
