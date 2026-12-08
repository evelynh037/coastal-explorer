"""Generate local Fivetran configuration JSON from configs/beaches.csv."""

from __future__ import annotations

import argparse
import csv
import json
import shutil
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
BEACHES_FILE = PROJECT_ROOT / "configs" / "beaches.csv"
DBT_BEACHES_SEED = (
    PROJECT_ROOT / "transformation" / "coastal_dbt" / "seeds" / "beaches.csv"
)
CONNECTOR_DIRECTORIES = {
    "inaturalist": PROJECT_ROOT / "ingestion" / "inaturalist",
    "noaa": PROJECT_ROOT / "ingestion" / "noaa",
}
DEFAULT_TAXON_IDS = "47549,85493,47115,47533,47178,39532"


def load_beaches() -> list[dict[str, object]]:
    with BEACHES_FILE.open(newline="", encoding="utf-8") as file:
        beaches = []
        for row in csv.DictReader(file):
            beaches.append(
                {
                    "beach_id": row["beach_id"],
                    "name": row["name"],
                    "lat": float(row["lat"]),
                    "lon": float(row["lon"]),
                    "radius_km": float(row["radius_km"]),
                    "noaa_station": row["noaa_station"],
                    "datum": row["datum"],
                }
            )
    if not beaches:
        raise ValueError(f"No beach rows found in {BEACHES_FILE}.")
    return beaches


def build_configuration(connector_name: str) -> dict[str, str]:
    beaches = load_beaches()
    if connector_name == "inaturalist":
        return {
            "beaches_json": json.dumps(beaches, separators=(",", ":")),
            "taxon_ids": DEFAULT_TAXON_IDS,
            "quality_grade": "research",
            "initial_lookback_days": "365",
            "overlap_hours": "48",
            "page_size": "200",
        }
    if connector_name == "noaa":
        return {
            "station_ids": ",".join(
                sorted({str(beach["noaa_station"]) for beach in beaches})
            ),
            "datum": "MLLW",
            "application": "coastal_explorer",
            "initial_lookback_days": "365",
            "overlap_days": "2",
            "prediction_days": "7",
        }
    raise ValueError(f"Unsupported connector: {connector_name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("connector", choices=sorted(CONNECTOR_DIRECTORIES))
    parser.add_argument(
        "--output",
        type=Path,
        help="Output file path (defaults to that connector's configuration.json).",
    )
    args = parser.parse_args()

    DBT_BEACHES_SEED.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(BEACHES_FILE, DBT_BEACHES_SEED)
    output = args.output or CONNECTOR_DIRECTORIES[args.connector] / "configuration.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(build_configuration(args.connector), indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Wrote {output}")


if __name__ == "__main__":
    main()
