# MongoDB Schema

The dashboard reads these collections through `MongoDBClient`; its methods and return types are in the [serving storage layer](architecture/layers/07-serving-storage.md).

Database: `bigdata` (set with `MONGO_DATABASE`). `docker/mongo/init-mongo.js` creates the collections and indexes on a fresh volume; `src/storage/load_to_mongodb.py` and `src/streaming/realtime_aggregator.py` create the unique indexes again if they are missing. MongoDB does not enforce a document schema; the tables below describe what the writers produce. Dates are stored as BSON dates in UTC; calendar dates such as `observed_on` are stored at 00:00 UTC.

## `observations`

One document per observation ID, written by two producers.

| Field | Type | Written by | Description |
| --- | --- | --- | --- |
| `observation_id` | long | batch, stream | iNaturalist or synthetic observation ID. Unique. |
| `observed_on` | date | batch, stream | Observation date. |
| `year`, `month` | int | batch, stream | Calendar fields derived from `observed_on`. |
| `latitude`, `longitude` | double | batch, stream | Coordinates. |
| `county` | string | batch, stream | Canonical county name from `config/county_mapping.json`. |
| `source` | string | batch, stream | `batch` for Silver data, `stream` for Kafka events. A batch reload sets `batch` again on replayed historical IDs. |
| `batch_loaded_at` | date | batch | Start time of the batch load that last wrote the document. |
| `timestamp` | date | stream | Event time from the Kafka message. |
| `associated_temperature` | double or null | stream | `avg_temperature` of the matching `monthly_statistics` document, or null when none exists. |
| `realtime_counted` | bool | stream | True once the ID has been counted in `realtime_statistics`; prevents double counting of replayed events. |
| `realtime_batch_key` | string | stream | `<stream run ID>:<Spark batch ID>` of the micro-batch that counted the ID; lets a retried batch finish its update. |

| Index | Keys | Options |
| --- | --- | --- |
| `idx_observation_id_unique` | `observation_id` | unique |
| `idx_county_date` | `county`, `observed_on` | |
| `idx_observed_on` | `observed_on` | |

## `monthly_statistics`

One document per county and calendar month, loaded from `data/gold/monthly_county_stats/`.

| Field | Type | Description |
| --- | --- | --- |
| `county` | string | Canonical county name. |
| `year`, `month` | int | Calendar month. |
| `observation_count` | int | Observations in the county and month; 0 when none were recorded. |
| `avg_temperature` | double or null | Monthly mean temperature (°C). |
| `temperature_anomaly` | double or null | `avg_temperature` minus the county's mean for the same calendar month over all years (°C). |
| `has_observations` | bool | `observation_count > 0`. |
| `temperature_category` | string or null | `Cold`, `Mild`, `Warm`, or `Hot`. |
| `correlation_coefficient` | double or null | The county's `pearson_r` from `correlations` (raw monthly mean temperature). |
| `batch_loaded_at` | date | Start time of the batch load. |

| Index | Keys | Options |
| --- | --- | --- |
| `idx_county_year_month_unique` | `county`, `year`, `month` | unique |

## `correlations`

One document per correlation group, loaded from `data/gold/correlations/`.

| Field | Type | Description |
| --- | --- | --- |
| `group_type` | string | `county`, `year`, or `overall`. |
| `group_value` | string | County name, year, or `all`. |
| `pearson_r`, `p_value` | double or null | Correlation of observation counts with the monthly mean temperature, and its two-sided p-value. |
| `anomaly_pearson_r`, `anomaly_p_value` | double or null | The same against `temperature_anomaly`; removes the shared seasonal cycle. |
| `sample_size` | int | County-month pairs in the group. |
| `months_with_observations` | int or null | County-month pairs in the group with at least one sighting. Null when loaded from Gold output that predates the field. |
| `small_sample` | bool | `sample_size < 10`; counts county-month pairs, not sightings. |
| `batch_loaded_at` | date | Start time of the batch load. |

| Index | Keys | Options |
| --- | --- | --- |
| `idx_group_type_value_unique` | `group_type`, `group_value` | unique |

## `realtime_statistics`

One document per county that has received streamed observations, maintained by the streaming job.

| Field | Type | Description |
| --- | --- | --- |
| `county` | string | Canonical county name. |
| `total_observations` | long | First-seen streamed observation IDs for the county. |
| `latest_observation_date` | date | Latest `observed_on` among the counted observations. |
| `recent_observations` | array | Up to 10 most recent counted observations, oldest first: `observation_id`, `observed_on`, `latitude`, `longitude`, `timestamp`, `associated_temperature`. |
| `window_counts` | array | Counted observations per tumbling one-minute window of the event `timestamp`, oldest first, for the latest 60 windows: `window_start` (date, UTC) and `observations`. Documents written before this field existed gain it on their next update. |
| `last_updated` | date | Time of the last update; the dashboard treats the stream as active when this is under 5 minutes old. |
| `stream_run_id` | string | ID stored in the streaming checkpoint directory. |
| `last_processed_batch` | long | Last Spark micro-batch applied for this run; guards against applying a retried batch twice. |

| Index | Keys | Options |
| --- | --- | --- |
| `idx_county_unique` | `county` | unique |
| `idx_last_updated` | `last_updated` | |

## Reload behaviour

The batch loader upserts by the unique keys above and then deletes documents of the same collection that were not written by the current load. In `observations` it only deletes documents whose `source` is not `stream`, so observations that arrived only through Kafka survive a batch reload. A reload counts every existing document as updated, because each one is stamped with the new `batch_loaded_at`. See the [serving storage layer](architecture/layers/07-serving-storage.md).
