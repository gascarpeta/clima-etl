"""ETL diário de clima para São Paulo e Curitiba."""

import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import json
import logging
import math
from pathlib import Path
import sqlite3
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parent
CITIES = {"sao-paulo": (-23.55, -46.63), "curitiba": (-25.43, -49.27)}
API = "https://archive-api.open-meteo.com/v1/archive"
METRICS = ("temperature_2m_max", "precipitation_sum")


def extract(latitude, longitude, start, end):
    query = urlencode({
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "daily": ",".join(METRICS),
        "timezone": "America/Sao_Paulo",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "models": "era5",
    })
    for attempt in range(1, 4):
        try:
            with urlopen(f"{API}?{query}", timeout=20) as response:
                return json.load(response)
        except HTTPError as error:
            if error.code != 429 and not 500 <= error.code <= 599:
                raise
            if attempt == 3:
                raise
        except (URLError, TimeoutError):
            if attempt == 3:
                raise
        logging.warning("Falha temporária na API. Tentativa %d de 3.", attempt)
        time.sleep(2 ** (attempt - 1))


def transform(city, payload, start, end):
    units = payload["daily_units"]
    if units[METRICS[0]] != "°C" or units[METRICS[1]] != "mm":
        raise ValueError(f"Unidades inesperadas para {city}")

    daily = payload["daily"]
    expected_days = [
        (start + timedelta(days=offset)).isoformat()
        for offset in range((end - start).days + 1)
    ]
    if daily["time"] != expected_days:
        raise ValueError(f"Cobertura de datas inválida para {city}")

    rows = []
    for day, temperature, rain in zip(
        daily["time"], daily[METRICS[0]], daily[METRICS[1]], strict=True
    ):
        if any(type(value) not in (int, float) or not math.isfinite(value)
               for value in (temperature, rain)) or rain < 0:
            raise ValueError(f"Medição inválida para {city} em {day}")
        rows.append((city, day, temperature, rain))
    return rows


def load(database, rows, start, end):
    database.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database)) as connection:
        connection.executescript((ROOT / "sql/schema.sql").read_text(encoding="utf-8"))
        with connection:
            connection.executemany("""
                INSERT INTO weather_daily (city, day, max_temp_c, rain_mm)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (city, day) DO UPDATE SET
                    max_temp_c = excluded.max_temp_c,
                    rain_mm = excluded.rain_mm
            """, rows)
            connection.execute("""
                INSERT INTO etl_runs (loaded_at, start_day, end_day, processed_rows)
                VALUES (?, ?, ?, ?)
            """, (datetime.now(timezone.utc).isoformat(), start.isoformat(),
                  end.isoformat(), len(rows)))


def run(database, start, end):
    rows = []
    for city, (latitude, longitude) in CITIES.items():
        logging.info("Extraindo %s de %s a %s", city, start, end)
        rows.extend(transform(city, extract(latitude, longitude, start, end), start, end))
    load(database, rows, start, end)
    logging.info("Carga concluída. %d registros processados.", len(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/weather.db"))
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--report", action="store_true", help="Exibe os agregados mensais.")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.report:
            with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                for row in db.execute((ROOT / "sql/report.sql").read_text(encoding="utf-8")):
                    print(*row, sep=" | ")
            return 0

        if (args.start is None) != (args.end is None):
            parser.error("informe --start e --end juntos")
        start, end = args.start, args.end
        if start is None:
            # A janela termina sete dias antes da data UTC para acomodar o atraso da fonte.
            end = datetime.now(timezone.utc).date() - timedelta(days=7)
            start = end - timedelta(days=6)
        if start > end or (end - start).days >= 366:
            parser.error("informe um intervalo de 1 a 366 dias")
        run(args.db, start, end)
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as error:
        logging.error("Falha no pipeline. %s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
