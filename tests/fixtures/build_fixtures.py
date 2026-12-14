"""Rebuild the integration-test fixtures from the checked-in raw data.

Run from the repository root:  python tests/fixtures/build_fixtures.py

Selection rule (kept deliberately simple so the fixtures can be regenerated and reviewed):
  * observations: the first eight rows, in file order, that belong to the three counties with the most
    observations among the counties that also have a temperature row;
  * temperatures: the rows of those three counties, with only the monthly columns of the years in which the
    selected observations were made.
"""

from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW_OBSERVATIONS = ROOT / "data" / "raw" / "Parnassius_obs_cleaned.csv"
RAW_TEMPERATURES = ROOT / "data" / "raw" / "Romania_County_Monthly_Temperatures_2000_2026.csv"
MAPPING = ROOT / "config" / "county_mapping.json"
HERE = Path(__file__).resolve().parent


def main() -> None:
    aliases = {key.casefold(): value for key, value in
               json.loads(MAPPING.read_text(encoding="utf-8"))["county_mapping"].items()}

    def canonical(name: str) -> str:
        name = (name or "").strip()
        return aliases.get(name.casefold(), name)

    with RAW_OBSERVATIONS.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        observation_fields = reader.fieldnames
        observations = list(reader)
    with RAW_TEMPERATURES.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        temperature_fields = reader.fieldnames
        temperatures = list(reader)
    county_field = temperature_fields[1]
    by_county = {canonical(row[county_field]): row for row in temperatures}

    counts = Counter(canonical(row["place_county_name"]) for row in observations
                     if canonical(row["place_county_name"]) in by_county)
    counties = [county for county, _ in counts.most_common(3)]
    selected = [row for row in observations if canonical(row["place_county_name"]) in counties][:8]
    counties = sorted({canonical(row["place_county_name"]) for row in selected})
    years = {row["observed_on"][:4] for row in selected}
    month_columns = [name for name in temperature_fields[2:] if name[1:5] in years]

    with (HERE / "observations_sample.csv").open("w", encoding="utf-8", newline="") as destination:
        writer = csv.DictWriter(destination, fieldnames=observation_fields)
        writer.writeheader()
        writer.writerows(selected)
    with (HERE / "temperatures_sample.csv").open("w", encoding="utf-8", newline="") as destination:
        writer = csv.writer(destination)
        writer.writerow(["", county_field, *month_columns])
        for index, county in enumerate(counties, start=1):
            row = by_county[county]
            writer.writerow([index, row[county_field], *(row[name] for name in month_columns)])
    print(f"{len(selected)} observations; counties {counties}; years {sorted(years)}; {len(month_columns)} month columns")


if __name__ == "__main__":
    main()
