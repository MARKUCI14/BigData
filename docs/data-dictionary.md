# Data Dictionary

This document describes the fields written by the current Bronze, Silver, and Gold processing stages. Source CSV fields are preserved where stated; generated data files are not checked in.

## Layers at a glance

| Layer | Dataset | Path (under `data/`) | Grain | Written by |
| --- | --- | --- | --- | --- |
| Raw | iNaturalist observations | `raw/Parnassius_obs_cleaned.csv` | One sighting | Source file (checked in) |
| Raw | Copernicus temperatures | `raw/Romania_County_Monthly_Temperatures_2000_2026.csv` | One county, all months in wide columns | Source file (checked in) |
| Bronze | Observations | `bronze/observations/` | One sighting | `ingest-observations` |
| Bronze | Temperatures | `bronze/temperatures/` | One county, all months in wide columns | `ingest-temperatures` |
| Silver | Observations | `silver/observations/` | One unique sighting | `silver-observations` |
| Silver | Temperatures | `silver/temperatures/` | One county and month | `silver-temperatures` |
| Gold | Monthly county statistics | `gold/monthly_county_stats/` | One county and month | `gold-monthly-statistics` |
| Gold | Correlations, trends, seasonal patterns, metadata | `gold/correlations/`, `gold/trends/`, `gold/seasonal_patterns/`, `gold/analytics_metadata.json` | One group, county-year or calendar month | `gold-analytics` |
| Serving | MongoDB collections | MongoDB database `bigdata` | See [MongoDB schema](mongodb-schema.md) | `gold-to-mongodb` and the streaming job |
| Stream | Rejected Kafka messages | `bronze/dead_letters/streaming/` | One rejected message | Streaming job |

Each layer keeps the fields of the previous one that are still meaningful and adds validation flags or derived values.

## Bronze: observations

Written to `data/bronze/observations/` from `Parnassius_obs_cleaned.csv`. CSV values are initially read as strings unless explicitly converted below.

| Field | Type | Description |
| --- | --- | --- |
| `id` | string | Source observation identifier; cast to long in Silver. |
| `observed_on` | date | Parsed source sighting date. A value is accepted when it starts with `YYYY-MM-DD` (alone or followed by a time); a value in any other format, or an impossible date such as `2021-02-29`, is excluded. |
| `latitude` | string | Source latitude; cast to double in Silver. |
| `longitude` | string | Source longitude; cast to double in Silver. |
| `county` | string | Trimmed county value from `place_county_name`; blank values become `Unknown`. |
| `year` | integer | Calendar year derived from `observed_on`; used for partitioning. |
| `ingestion_timestamp` | timestamp | Spark processing time when the row was ingested. |
| `source_file` | string | Input CSV filename. |
| `data_source` | string | Constant `inaturalist`. |

## Bronze: temperatures

Written to `data/bronze/temperatures/` from `Romania_County_Monthly_Temperatures_2000_2026.csv`.

| Field | Type | Description |
| --- | --- | --- |
| `County` | string | County as named in the source CSV; standardized in Silver. |
| `XYYYY.MM` | double or null | One source column per month, for example `X2020.06`; monthly mean temperature in °C. |
| `ingestion_timestamp` | timestamp | Spark processing time when the data was ingested. |
| `source_file` | string | Input CSV filename. |
| `data_source` | string | Constant `copernicus`. |

The source's unnamed numeric row-index column is discarded during ingestion. Null-like strings become null values; other nonnumeric readings are preserved as null when converted.

## Silver: observations

Written to `data/silver/observations/`, partitioned by `year`.

| Field | Type | Description |
| --- | --- | --- |
| `id` | long | Stable source observation ID; duplicate IDs are reduced to one row. |
| `observed_on` | date | Parsed date of the sighting. |
| `latitude` | double | Parsed latitude. |
| `longitude` | double | Parsed longitude. |
| `county` | string | Trimmed canonical county name from `config/county_mapping.json`. Matching ignores case, and the cedilla letters ş and ţ are read as the comma-below letters ș and ț used by the canonical names. |
| `year` | integer | Year extracted from `observed_on`; partition key. |
| `month` | integer | Calendar month, 1–12. |
| `day` | integer | Day of month, 1–31. |
| `county_validated` | boolean | True if county is in the configured canonical county list. |
| `coordinates_validated` | boolean | True if the coordinates are inside the broad Romania bounds (latitude 43.5–48.5, longitude 20.0–30.5, edges included). The bounds are a rectangle, not the national border, so a point in a neighbouring country that falls inside it is also valid. A missing or non-numeric coordinate is false. |
| `ingestion_timestamp` | timestamp | Inherited Bronze ingestion time. |
| `source_file` | string | Inherited source filename. |
| `data_source` | string | Inherited source label. |

Rows without a valid date or county are removed. Coordinates outside the configured bounds are flagged, not removed.

## Silver: temperatures

Written to `data/silver/temperatures/`, partitioned by `year`. The wide month columns are unpivoted into one row per county and month.

| Field | Type | Description |
| --- | --- | --- |
| `county` | string | Canonical county name from `config/county_mapping.json`, matched with the same rules as Silver observations (case-insensitive; cedilla ş and ţ read as ș and ț). |
| `year` | integer | Four-digit calendar year parsed from the source column. |
| `month` | integer | Calendar month, 1–12. |
| `avg_temperature` | double | Monthly mean temperature in °C. |
| `temperature_validated` | boolean | False when the value is outside the configured plausible range; such values are retained and flagged. |

## Gold: monthly county statistics

Written to `data/gold/monthly_county_stats/`, partitioned by `year`. Grain: one county/year/month temperature row, left joined to observation counts.

| Field | Type | Description |
| --- | --- | --- |
| `county` | string | Canonical county. |
| `year` | integer | Calendar year. |
| `month` | integer | Calendar month, 1–12. |
| `observation_count` | integer | Number of Silver observations for the county and month; zero means no matching source record. |
| `avg_temperature` | double or null | County's monthly mean temperature in °C. Missing values remain null. |
| `temperature_anomaly` | double or null | `avg_temperature` minus the mean of the same county and calendar month over all years in this table (°C). Positive means warmer than usual for that month; null when the temperature is missing. |
| `has_observations` | boolean | True when `observation_count` is greater than zero. |
| `temperature_category` | string or null | `Cold` (<5 °C), `Mild` (<15 °C), `Warm` (≤25 °C), or `Hot` (>25 °C); null if temperature is missing. |

## Gold: analytical outputs

### Correlations (`data/gold/correlations/`)

| Field | Type | Description |
| --- | --- | --- |
| `group_type` | string | `county`, `year`, or `overall`. |
| `group_value` | string | County name, year text, or `all`. |
| `pearson_r` | double or null | Pearson correlation between monthly mean temperature and observation count. Dominated by the seasonal cycle shared with the flight period. |
| `p_value` | double or null | Two-sided p-value for `pearson_r`; null for undefined or fewer than three paired records. |
| `anomaly_pearson_r` | double or null | Pearson correlation between `temperature_anomaly` and observation count: whether warmer than usual months have more records. |
| `anomaly_p_value` | double or null | Two-sided p-value for `anomaly_pearson_r`, with the same null rules. |
| `sample_size` | integer | Number of non-null county-month pairs in the group. Most of these months have no sighting. |
| `months_with_observations` | integer | Number of those county-month pairs with at least one sighting. It shows how little data a coefficient rests on. |
| `small_sample` | boolean | True when `sample_size` (county-month pairs, not sightings) is below the configured threshold of 10. See [data notes](data-notes.md). |

### Yearly trends (`data/gold/trends/`)

| Field | Type | Description |
| --- | --- | --- |
| `county` | string | Canonical county. |
| `year` | integer | Calendar year. |
| `total_observations` | long | Sum of monthly observation counts. |
| `previous_year_observations` | long or null | Prior available calendar year's total. |
| `year_over_year_change_pct` | double or null | Percentage change when the previous consecutive year has a nonzero total. |

### Seasonal patterns (`data/gold/seasonal_patterns/`)

| Field | Type | Description |
| --- | --- | --- |
| `month` | integer | Calendar month, 1–12. |
| `avg_observations` | double | Mean county-month observation count for the month. |
| `total_observations` | long | Sum of county-month observation counts for the month. |
| `county_month_records` | long | Number of county-month rows contributing to the summary. |
| `is_peak_month` | boolean | True for the month(s) with the largest mean observation count. |

### Analytics metadata (`data/gold/analytics_metadata.json`)

A JSON document written next to the correlation, trend and seasonal outputs, so that the numbers carry their own method description.

| Key | Type | Description |
| --- | --- | --- |
| `generated_at_utc` | string | ISO-8601 time at which the analytics job wrote the files. |
| `source` | string | Absolute path of the Gold monthly statistics that were read. |
| `correlation_method` | string | Pearson product-moment correlation with a two-sided p-value. |
| `anomaly_definition` | string | How `temperature_anomaly` is calculated. |
| `anomaly_correlation_purpose` | string | Why `anomaly_pearson_r` is reported next to `pearson_r`. |
| `p_value_null_when_sample_size_below` | integer | Smallest sample size that gets a p-value (3). |
| `small_sample_threshold` | integer | Sample size below which `small_sample` is true (10). |
| `small_sample_definition` | string | What `sample_size` and `months_with_observations` count. |
| `undefined_correlation` | string | When `pearson_r` and `p_value` are null. |
| `caveat` | string | Reminder that observation counts are reported sightings, not abundance. |

## Streaming: dead-letter records

Written to `data/bronze/dead_letters/streaming/batch_id=<n>/` as Parquet, one directory per Spark micro-batch that rejected at least one message. A message is rejected when it is not valid JSON, lacks a required field, has an invalid date, has a county outside the canonical list, or has coordinates outside the broad Romania bounds. Rewriting a batch replaces its directory, so a retried micro-batch does not duplicate records.

| Field | Type | Description |
| --- | --- | --- |
| `topic` | string | Kafka topic the message came from. |
| `partition` | integer | Kafka partition. |
| `offset` | long | Kafka offset within the partition. |
| `raw_value` | string | The message value exactly as received. |
| `invalid_reason` | string | Why the message was rejected (`invalid JSON message`, or the list of failed field checks). |
| `processed_at` | timestamp | When the streaming job rejected the message. |
| `stream_batch_id` | long | Spark micro-batch number. |

## Streaming: Kafka event

Accepted messages have the fields `id`, `observed_on`, `latitude`, `longitude`, `county`, `timestamp` and `source`, defined in the [Kafka event contract](data-model.md#kafka-event-contract-current-implementation). After validation the streaming job writes them to the MongoDB `observations` collection with the same field names as the batch documents (`id` becomes `observation_id`) and adds the real-time fields `timestamp`, `associated_temperature`, `realtime_counted` and `realtime_batch_key`.

## MongoDB naming

MongoDB observation documents rename Silver `id` to `observation_id`. Collections and their query schemas are described in [MongoDB schema documentation](mongodb-schema.md). Realtime documents add `realtime_counted`, event timestamps, stream-run metadata, and county-level totals; they are not part of the historical Gold schema.
