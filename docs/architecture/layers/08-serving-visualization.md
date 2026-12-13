# Serving visualization layer

This page describes the Streamlit dashboard in `src/dashboard/`. It reads MongoDB only through `MongoDBClient` (see the [serving storage layer](07-serving-storage.md)); it never reads the Parquet files.

## Structure

| File | Role |
| --- | --- |
| `src/dashboard/app.py` | The entry point: page settings, the project header, one cached `MongoDBClient`, the navigation, the shared sidebar filters and the footer. |
| `src/dashboard/pages/historical_analysis.py` | Historical observation patterns. |
| `src/dashboard/pages/temperature_analysis.py` | County temperature patterns. |
| `src/dashboard/pages/correlation_analysis.py` | Temperature and observation correlation. |
| `src/dashboard/pages/realtime_monitoring.py` | Streamed observations and county statistics. |

Each page exposes `render(client, filters)`. The data preparation of a page is kept in small functions so it can be tested without a browser.

## Navigation, header and footer

`app.py` uses `st.navigation` with four pages, in this order: Historical Analysis, Temperature Analysis, Correlation Analysis and Real-Time Monitoring. The first is the default and is served at the root URL; the others have their own URL (`/temperature-analysis`, `/correlation-analysis`, `/real-time-monitoring`). Because the pages are declared with `st.navigation`, Streamlit does not list the files of `pages/` on its own, so the sidebar shows exactly these four entries.

Above every page the header shows the project title ("Clouded Apollo (Parnassius mnemosyne) in Romania"), a short description and the data sources with links: [iNaturalist](https://www.inaturalist.org/pages/about) observations and the [Copernicus Climate Data Store](https://climate.copernicus.eu/climate-data-store) temperatures, with a note that counts are reported sightings, not population estimates. The footer under every page credits the team: the project slogan and the team members listed in the [README](../../../README.md#team). The page settings are the title "Clouded Apollo Analytics", the 🦋 icon and the wide layout.

## Shared filters and empty states

The sidebar shows the navigation first and the filters under it: a county multiselect (empty means all counties) and a year range slider covering every year that has observations or monthly temperatures. The entry point reads them on every run, so they keep their values when you switch pages. Pages receive them as `filters["counties"]` and `filters["years"]`.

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

## Temperature Analysis page

The page analyses the monthly county temperatures in `monthly_statistics` for the selected years and counties. Every chart is a Plotly figure and every title, axis and colour bar names the unit, °C. A row without a temperature is dropped; a missing temperature is never read as 0 °C.

- **Average temperature heatmap:** county × month, the mean over the selected years. Counties run from the warmest to the coldest annual mean, and the chart grows taller with the number of counties.
- **Temperature evolution:** the yearly mean of each county. With no county selected, the 42 counties are drawn faded behind a bold national mean (the mean of the county yearly means); with counties selected, one line per county.
- **Monthly temperature pattern:** the mean of each calendar month over the years, with a band from the coolest to the warmest year. The selected counties are averaged first, so the band shows variation from year to year, not differences between counties.
- **County comparison:** one box per county, built from the county's yearly means, ordered by median. Using yearly means keeps the summer–winter swing, which is the same everywhere, out of the boxes.
- **Trend by county:** a county multiselect (the sidebar counties, or the three warmest when none are selected; it only changes this chart), with a dashed least-squares line per county and its slope in °C per decade in the caption. The slope describes the selected years only. It is a descriptive figure over a short series, not a climate projection.

**Only complete years are used for yearly figures.** A year counts when every county in the selection has all 12 months. The bundled data ends in September 2026, so 2026 has 9 months; a January–September mean is warmer than a full-year mean and would draw a false rise at the end of the evolution and trend charts. The page leaves such years out of the yearly charts (evolution, comparison, trend) and the captions say which ones (for the bundled data: "2026 (9 of 12 months)"). The heatmap and the monthly pattern average per month, so they use every available month. If the selected range has no complete year, the yearly charts are replaced by a message.

The page code is split into functions that prepare data (`prepare_monthly`, `yearly_means`, `heatmap_matrix`, `seasonal_pattern`, `trend_slope_per_decade`) and functions that build figures, with `render` only drawing them. They are covered by `tests/test_dashboard_temperature.py`.

## Correlation Analysis page

The page pairs every county-month's mean temperature with its number of reported sightings, using the monthly county statistics for the selected years and counties. It recalculates every coefficient from those pairs with `scipy.stats.pearsonr`, so the filters apply; the Gold `correlations` collection holds the same figures for the whole data set. See [data notes](../../data-notes.md#correlations) for how the Gold values are computed.

- **Cards:** reported sightings, county-months with at least one sighting, and the number of county-month pairs. On the bundled data that is 71 sightings in 47 of 13,482 pairs, so more than 99% of the pairs are zeros.
- **Temperature measure:** a radio chooses the seasonally adjusted anomaly (default) or the monthly mean. The anomaly removes the seasonal cycle that temperature and the flight period share.
- **Scatter:** county-months with at least one sighting, coloured by county, with the tooltip showing county, year, month, temperature, anomaly and count. A checkbox also draws the zero county-months as faint grey points, and another adds one linear trend fitted to all pairs. Drawing only the pairs with sightings keeps the chart readable; the coefficients always use every pair.
- **Coefficient summary:** overall, per county and per year, each with sample size, the number of county-months with sightings, Pearson r, a 95% confidence interval (Fisher z, from four pairs), the two-sided p-value and a strength label (negligible below |r| 0.1, weak below 0.3, moderate below 0.5, otherwise strong) for both temperature measures. A note column explains missing or fragile rows ("No sightings", "Fewer than 3 pairs", fewer than 10 county-months with sightings). Groups without a coefficient are hidden until the checkbox "Show groups without a coefficient" is ticked.
- **Interpretation:** written from the overall numbers. It quotes r, the interval and p, says when a p-value below 0.05 comes only from a large sample with a negligible coefficient (for the bundled data, r = 0.036 with p = 0.00003 for 13,482 pairs), warns when fewer than 10 county-months have sightings, and repeats that this is an association and that observer effort is not controlled.
- **Seasonal overlay:** the average sightings and the average temperature per calendar month, on two vertical axes.
- **County comparison:** two or three counties (default: the ones with the most sightings in the selection). Each panel shows the average sightings per calendar month as bars and the mean temperature as a line, with the scales shared across panels, and a table with sample size, months with sightings, r, interval and p for each county.
- **Limitations (expander):** an observation is not a population count, observer effort and reporting habits, correlation is not causation, pairs are not independent observations, a p-value is not an effect size, and the p-values are not corrected for repeated measurements or multiple comparisons.

## Real-Time Monitoring page

The page polls MongoDB: a fragment re-runs every N seconds (sidebar slider, 5–60 s, default 10), reading `realtime_statistics` and the newest streamed documents in `observations`. Streamlit cannot be pushed to, so each refresh is a new read. The time the page compares against is read once per refresh.

- **Filters.** The county filter applies to the KPIs, chart, feed and map. The year filter does **not** apply: the producer replays historical sightings with the time of production as `timestamp`, so filtering on the sighting's `observed_on` would hide live events. A caption on the page says so.
- **Status indicator.** Green when any county's `last_updated` is at most 5 minutes old, red otherwise. It always looks at every county, whatever the county filter says, because the health of the pipeline does not depend on which county you are looking at. The text gives the time since the last update. If no county has ever been updated it says so; if data exists but the stream stopped it says "no new events for N min; showing the last known data".
- **KPIs.** *Streaming observations* is the sum of `total_observations` for the selected counties. *Received in the last hour* and *Active counties (last hour)* come from `window_counts`: a one-minute window counts while it still overlaps the last hour, so the figures are accurate to the minute, and a county is active when it has at least one event in those windows. *Latest processed event* is the newest event `timestamp` among the streamed observations of the selected counties (event time, when the producer created it); a caption gives its age.
- **Observations per county:** the cumulative `total_observations` of each selected county as a horizontal bar chart.
- **Recent observations:** the 20 newest streamed observations, newest first, with the columns Timestamp (UTC), County, Coordinates and Observation ID. Events without valid coordinates have an empty Coordinates cell.
- **Map:** the same 20 events. Points that were not in the previous refresh are larger and orange, and the caption counts them (the first refresh highlights nothing). The chart keeps its pan and zoom when it is redrawn.
- **No data:** when no county has statistics and there are no streamed observations, the page shows the red indicator and "No streaming data available. Start the Kafka producer and Spark streaming consumer." If MongoDB cannot be read during a refresh, the page shows a warning and tries again at the next refresh; a refresh against an unreachable MongoDB can take about 16 s (see [serving storage](07-serving-storage.md#reading-the-data-mongodbclient)).

The data preparation is in functions that take the current time as an argument (`stream_status`, `last_hour`, `prepare_feed`, `feed_table`, `new_ids`, `map_frame`), covered by `tests/test_dashboard_realtime.py`.

