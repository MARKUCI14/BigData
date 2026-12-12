# Data notes: method and limits of the analytics

This page explains how the Gold analytics are computed and how far they can be interpreted. The code is `src/processing/compute_correlations.py`; field definitions are in the [data dictionary](data-dictionary.md). Every output is also described in `data/gold/analytics_metadata.json`, which the job writes next to the results.

## What the numbers measure

The observation counts are **reported sightings** from iNaturalist, not population estimates. A county-month with no sighting means no record exists in the supplied file; it does not show the butterfly was absent. Sightings depend on how many people were outdoors, where they looked and what they chose to report, so a pattern in the counts may reflect observer effort rather than the butterflies.

The temperature is the Copernicus monthly mean for the county. A correlation between the two is an **association**. It does not show that temperature causes more or fewer sightings.

## Correlations

- **Method:** Pearson product-moment correlation with a two-sided p-value, computed in three groupings: per county (all months and years), per year (all counties and months), and overall.
- **Two temperature measures:** `pearson_r` uses the monthly mean temperature. Both temperature and the butterfly's flight period follow the seasons, so this coefficient mostly reflects the season. `anomaly_pearson_r` uses the temperature anomaly, which is the monthly mean minus the same county's mean for that calendar month over all years. It asks whether months warmer than usual have more sightings.
- **Undefined results:** when the observation counts in a group are all the same, for example a county or a year with no sightings, the correlation is undefined. `pearson_r` and `p_value` are then null. On the bundled data this affects about half of the groups. A p-value is also null when fewer than three pairs exist.
- **Sample size:** `sample_size` is the number of county-month pairs in the group (321 for a county, hundreds for a year), and most of them have no sighting. Because of this, `small_sample` (below 10 pairs) almost never applies, even though the data are sparse. Use `months_with_observations`, the number of those pairs with at least one sighting, to judge how much data a coefficient rests on. On the bundled data the busiest county has 11 sightings in total and 18 of the 19 counties with sightings have fewer than 10.
- **Reading a coefficient:** with so few non-zero months, a coefficient from one county or year is unstable and a small p-value from the overall group can still describe a very weak association. Report the sample size and `months_with_observations` next to any coefficient.
- **In the dashboard:** the Correlation Analysis page recalculates these coefficients for the selected counties and years and adds a 95% confidence interval (Fisher z) and a verbal strength (negligible below |r| 0.1, weak below 0.3, moderate below 0.5, otherwise strong). On the bundled data the overall mean-temperature coefficient is 0.036 with p = 0.00003: it is statistically detectable only because there are 13,482 county-months, and it is negligible in size. Only 47 of those county-months contain a sighting.

## Yearly trends

`trends` holds the total sightings per county and year. `year_over_year_change_pct` is the change from the previous year as a percentage of the previous year. It is null for the first year, when the previous year has no row or is not the directly preceding year, and when the previous year's total is zero.

## Seasonal patterns

`seasonal_patterns` averages the observation count of every county-month record by calendar month across all years and counties. `is_peak_month` marks the month or months with the highest average, so a tie marks several.

## Keeping results current

The batch pipeline reuses a stage's output when it exists and is newer than its inputs, and code changes alone do not make output stale. After pulling changes to the processing code, rebuild with `docker compose run --rm mongodb-seed --force` so the Gold data and MongoDB match the current code. See the [batch pipeline](pipelines/batch-pipeline.md).
