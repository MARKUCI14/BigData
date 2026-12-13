# Test fixtures

Small slices of the real project data, used by `tests/test_integration.py`.

| File | Content |
| --- | --- |
| `observations_sample.csv` | 8 iNaturalist observations of Clouded Apollo (`id, observed_on, latitude, longitude, place_county_name`), copied unchanged from `data/raw`. |
| `temperatures_sample.csv` | The monthly mean temperature rows of 3 counties (Brașov, Cluj, Ilfov), copied unchanged, restricted to the 48 month columns of the years in which the observations were made (2013, 2015, 2016, 2018). |

## How the rows were chosen

`build_fixtures.py` applies one fixed rule, so the files can be rebuilt and reviewed:

1. Take the 3 counties with the most observations that also have a temperature row.
2. Take the first 8 observations of those counties, in file order.
3. Keep the temperature rows of those counties and only the month columns of the years used in step 2.

Only real rows are used; nothing was edited or invented. Five Brașov observations are spelled "Brasov" in the source, so the test also covers county standardization.

## Regenerate

```bash
python tests/fixtures/build_fixtures.py
```

This reads `data/raw` and overwrites both CSV files. Changing the fixtures changes the expected values only if the test logic depends on a specific county or year: the expected results are computed from these files, not hard-coded, apart from a few readable sanity checks (3 counties, 5/1/2 observations per county, 48 months).
