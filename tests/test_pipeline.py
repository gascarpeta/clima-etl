from datetime import date
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pipeline


DAY = date(2025, 1, 1)


def payload(rain):
    return {
        "daily_units": {"temperature_2m_max": "°C", "precipitation_sum": "mm"},
        "daily": {"time": [DAY.isoformat()], "temperature_2m_max": [25],
                  "precipitation_sum": [rain]},
    }


class PipelineTests(unittest.TestCase):
    def test_reprocessing_updates_measurements_without_duplicates(self):
        with TemporaryDirectory() as directory:
            database = Path(directory) / "weather.db"
            with patch("pipeline.extract", side_effect=[payload(2), payload(4),
                                                       payload(3), payload(5)]):
                pipeline.run(database, DAY, DAY)
                pipeline.run(database, DAY, DAY)
            with pipeline.closing(sqlite3.connect(database)) as db:
                self.assertEqual(db.execute(
                    (pipeline.ROOT / "sql/report.sql").read_text(encoding="utf-8")
                ).fetchall(), [
                    ("curitiba", "2025-01", 1, 25.0, 5.0),
                    ("sao-paulo", "2025-01", 1, 25.0, 3.0),
                ])
                self.assertEqual(db.execute("SELECT count(*) FROM etl_runs").fetchone(), (2,))

    def test_invalid_second_city_prevents_partial_load(self):
        with TemporaryDirectory() as directory:
            database = Path(directory) / "weather.db"
            with patch("pipeline.extract", side_effect=[payload(2), payload(None)]):
                with self.assertRaisesRegex(ValueError, "Medição inválida"):
                    pipeline.run(database, DAY, DAY)
            self.assertFalse(database.exists())

    def test_rejects_missing_dates(self):
        response = payload(2)
        response["daily"]["time"] = []
        with self.assertRaisesRegex(ValueError, "Cobertura"):
            pipeline.transform("curitiba", response, DAY, DAY)

    def test_retries_transient_connection_error(self):
        with patch("pipeline.urlopen", side_effect=[
            pipeline.URLError("timeout"), unittest.mock.MagicMock(),
        ]) as request, patch("pipeline.time.sleep"), patch(
            "pipeline.json.load", return_value=payload(2)
        ):
            self.assertEqual(pipeline.extract(-25.43, -49.27, DAY, DAY), payload(2))
            self.assertEqual(request.call_count, 2)


if __name__ == "__main__":
    unittest.main()
