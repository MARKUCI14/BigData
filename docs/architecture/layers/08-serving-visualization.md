# Serving visualization layer

This page describes the Streamlit dashboard in `src/dashboard/`. It reads MongoDB only through `MongoDBClient` (see the [serving storage layer](07-serving-storage.md)); it never reads the Parquet files.

## Structure

| File | Role |
| --- | --- |
| `src/dashboard/app.py` | Page setup, one cached `MongoDBClient`, the sidebar (page selector and the shared filters) and the dispatch to a page. |
| `src/dashboard/pages/historical_analysis.py` | Historical observation patterns. |
| `src/dashboard/pages/temperature_analysis.py` | County temperature patterns. |
| `src/dashboard/pages/correlation_analysis.py` | Temperature and observation correlation. |
| `src/dashboard/pages/realtime_monitoring.py` | Streamed observations and county statistics. |

Each page exposes `render(client, filters)`. The data preparation of a page is kept in small functions so it can be tested without a browser.

## Shared filters and empty states

The sidebar offers a county multiselect (empty means all counties) and a year range slider covering every year that has observations or monthly temperatures. Pages receive them as `filters["counties"]` and `filters["years"]`.

- If MongoDB cannot be reached, the page shows a warning with the connection detail instead of failing. Each attempt can take about 16 s to give up; see the [serving storage layer](07-serving-storage.md#reading-the-data-mongodbclient).
- If MongoDB is reachable but has no observation or temperature data, the page asks you to run the batch pipeline.
- A page shows an information message, not an error, when its filters leave no data.

## Historical Analysis page

The page analyses the observations in `observations` for the selected years and counties.

- **Live stream events are left out by default.** Events that arrived through Kafka (`source = stream`) are dated when they were produced, so they would add recent dates and months that are not historical sightings. The checkbox "Include live stream events" adds them; the Real-Time Monitoring page is where they belong.
- **Cards:** total observations, counties with observations, the first and last observation date, and the most active county (ties go to the first county alphabetically).
- **Yearly trend:** one point for every year of the selected range. A year without records is shown as 0, which only means no record exists in the supplied data. It does not show that the species was absent.
- **Monthly distribution:** observations per calendar month over the selected years. The peak flight season is every month with at least half as many observations as the busiest month, so tied months are all highlighted; the caption names the months and their share of all sightings (for the bundled data: May–Jun, 92% of the 71 historical sightings).
- **County comparison:** a horizontal bar chart of observations per county, most active first.
- **Map:** one point per observation that has numeric latitude and longitude, coloured by county. Observations without coordinates still count in every other chart.
- **Detailed table (expander):** ID, date, county, latitude, longitude and source, newest first. Click a column header to sort. A month multiselect and an observation ID search narrow the rows, and the caption states how many of the selected observations are shown.

All figures are reported sightings, not population counts: they depend on where and when people looked.
