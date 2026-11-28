# NiFi – ETL Processing (Member 3)

Apache NiFi reads the raw COVID-19 records from Kafka topic `covid-data`, validates and
cleans them, and publishes the result to `covid-cleaned`. Records that fail a rule are
**not discarded**: they go to `covid-invalid`.

```
Python producer ──► covid-data ──► NiFi (this folder) ──┬─► covid-cleaned ──► Spark
                                                        └─► covid-invalid  (rejected records)
```

Files in this folder:

| File | Purpose |
|---|---|
| `covid-etl-flow.json` | Exported NiFi flow (process group `covid-etl`) including its Controller Services |
| `README.md` | This document |

---

## 1. Setup

NiFi runs as the `nifi` service in the root `docker-compose.yml`, next to Kafka.

```bash
docker compose up -d
docker compose ps          # kafka and nifi must be "Up"
docker logs -f nifi        # first start takes 2-5 minutes
```

Open **https://localhost:8443/nifi** (use `localhost`, not `127.0.0.1`: NiFi answers
`400 Invalid SNI` when opened by IP). The browser warns about the self-signed certificate;
continue anyway.

Login (local development only, defined in `docker-compose.yml`):
`admin` / `adminadmin1234`. NiFi requires a password of at least 12 characters.

### Kafka connection (important)

NiFi runs **inside Docker**, so `localhost` means the NiFi container itself, not Kafka.
Kafka therefore has two listeners in `docker-compose.yml`:

| Listener | Address | Used by |
|---|---|---|
| `PLAINTEXT` | `localhost:9092` | programs on the host (the Python producer) |
| `INTERNAL`  | `kafka:29092`    | other containers (NiFi) |

The Kafka connection in NiFi is the Controller Service `Kafka3ConnectionService`:

| Property | Value |
|---|---|
| Bootstrap Servers | `kafka:29092` |
| Security Protocol | `PLAINTEXT` (Kafka has no TLS; `SSL` makes the connection fail silently) |

No credentials are used or stored.

### Importing the flow into another NiFi

1. In the NiFi canvas, drag the **Process Group** icon onto the canvas and use the upload
   (import) option in the dialog to select `nifi/covid-etl-flow.json`.
2. Open the group, then **Operation panel ▸ ⚙ ▸ Controller Services**.
3. **Enable** all four services: `Kafka3ConnectionService`, `JsonTreeReader`,
   `JsonRecordSetWriter`, `SimpleKeyValueLookupService` (the export stores them disabled).
4. Make sure the three topics exist (section 6), then start the group.

---

## 2. Topics

| Topic | Direction | Content |
|---|---|---|
| `covid-data` | input | raw JSON records from the Python producer |
| `covid-cleaned` | output | valid records with standardised country names (key = `country`) |
| `covid-invalid` | output | rejected records, content unchanged |

## 3. Record format

The producer's `to_message()` is the source of truth. One JSON object per message:

```json
{"country":"Egypt","date":"2020-05-01","new_cases":358,"new_deaths":13,
 "total_cases":5895,"total_deaths":406,"total_recovered":1522,"active_cases":3967}
```

| Field | Type | Required |
|---|---|---|
| `country` | string | yes |
| `date` | string `YYYY-MM-DD` | yes |
| `new_cases`, `new_deaths`, `total_cases`, `total_deaths`, `total_recovered`, `active_cases` | integer or `null` | no |

A missing number means "unknown", not zero. NiFi never turns `null` into `0`.

---

## 4. The flow (`covid-etl`)

```
ConsumeKafka ──success──► ValidateRecord ──valid──► LookupRecord ──success──► QueryRecord ──non_negative──► PublishKafka ──► covid-cleaned
     │                         │ invalid, failure        │ failure               │ negative, non_country, failure
     │ parse failure           ▼                         ▼                       ▼
     └──────────────────► invalid-log ◄─────────────────┴───────────────────────┘
                               │ success
                               ▼
                         publish-invalid ──► covid-invalid
```

`PublishKafka` and `publish-invalid` also send their own `failure` relationship back to
`invalid-log` (temporary design, see "Known limitations").

### Controller Services

| Service | Purpose / key settings |
|---|---|
| `Kafka3ConnectionService` | Connection to Kafka, see section 1 |
| `JsonTreeReader` | Reads JSON using an Avro schema typed in the *Schema Text* property. `country` is a required string, `date` is `int` with `logicalType: date` and Date Format `yyyy-MM-dd`, the six numbers are `["null","long"]` |
| `JsonRecordSetWriter` | Writes JSON, *Inherit Record Schema*, Date Format `yyyy-MM-dd`, *Suppress Null Values = Never Suppress*, *Output Grouping = One Line Per Object* |
| `SimpleKeyValueLookupService` | The country-name table (section 5) |

### Processors

| Processor | Configuration | Purpose |
|---|---|---|
| `ConsumeKafka` | Topics `covid-data`, Group ID `nifi-covid-etl`, Auto Offset Reset `earliest`, Processing Strategy `RECORD`, reader/writer above | Reads messages as records. A message that is not valid JSON, or whose `date` cannot be parsed, leaves through `parse failure` |
| `ValidateRecord` | Allow Extra Fields `false`, Strict Type Checking `true` | Checks every record against the schema: required fields present, correct types, no unknown fields |
| `LookupRecord` | Lookup Service `SimpleKeyValueLookupService`, Record Update Strategy `Replace Existing Values`, Routing Strategy `Route to 'success'`, property `country` = `/country` | Replaces the country name using the table. Names not in the table are left unchanged |
| `QueryRecord` | SQL below | Splits records into three groups |
| `PublishKafka` | Topic `covid-cleaned`, Message Key Field `country`, Failure Strategy `Route to Failure` | Publishes valid records |
| `invalid-log` | `LogAttribute` | Logs every rejected FlowFile and forwards it |
| `publish-invalid` | `PublishKafka`, Topic `covid-invalid`, no Record Reader/Writer | Publishes rejected content unchanged (also text that is not JSON) |

`QueryRecord` properties (each property name is a relationship; `original` is terminated):

- `non_negative`: country not in the non-country list AND every number is `>= 0` or `null`
- `negative`: country not in the non-country list AND at least one number is `< 0`
- `non_country`: `country IN ('Diamond Princess','MS Zaandam','Others')`

The numeric checks use `COALESCE(x,0)`, so a `null` passes the check while the stored value
stays `null`.

---

## 5. Data quality rules

> **Assumption:** these rules were proposed by Member 3 and are pending confirmation by
> Member 4 (`docs/data_quality_rules.md`). Update this table if they change.

| Case | Rule | Where | Destination |
|---|---|---|---|
| Not valid JSON | reject | `ConsumeKafka` (parse failure) | `covid-invalid` |
| Invalid date (e.g. `2020-13-45`) | reject | `ConsumeKafka` (reader cannot parse the date) | `covid-invalid` |
| Missing `country` or `date` | reject | `ValidateRecord` | `covid-invalid` |
| Wrong type (e.g. text in a number), unknown extra field | reject | `ValidateRecord` | `covid-invalid` |
| Negative number | reject | `QueryRecord` (`negative`) | `covid-invalid` |
| `Diamond Princess`, `MS Zaandam`, `Others` (not countries) | reject | `QueryRecord` (`non_country`) | `covid-invalid` |
| `null` number | keep as `null` | all | `covid-cleaned` |
| Alternative country spelling | standardise | `LookupRecord` | `covid-cleaned` |

Country standardisation table (`SimpleKeyValueLookupService`):

| Source name | Standard name |
|---|---|
| `Mainland China` | `China` |
| `Bahamas, The`, `The Bahamas` | `Bahamas` |
| `Gambia, The`, `The Gambia` | `Gambia` |
| `Republic of Ireland` | `Ireland` |
| `Congo (Brazzaville)` | `Republic of the Congo` |
| `Cape Verde` | `Cabo Verde` |
| `East Timor` | `Timor-Leste` |
| `Holy See` | `Vatican City` |
| `occupied Palestinian territory`, `West Bank and Gaza` | `Palestine` |
| `('St. Martin',)` | `St. Martin` |

`US`, `UK` and `Burma` are intentionally left unchanged.

What the producer already does (and NiFi does not repeat): trims spaces, formats the date,
removes duplicate rows, converts negative or unreported values to `null`, computes
`new_cases` / `new_deaths`.

---

## 6. How to test

Create the topics if needed:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic covid-data    --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic covid-cleaned --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic covid-invalid --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Send hand-written test records (PowerShell):

```powershell
@'
{"country":"Mainland China","date":"2020-06-01","new_cases":5,"new_deaths":0,"total_cases":100,"total_deaths":4,"total_recovered":90,"active_cases":6}
{"country":"France","date":"2020-08-01","new_cases":null,"new_deaths":null,"total_cases":500,"total_deaths":null,"total_recovered":null,"active_cases":null}
{"country":"Egypt","date":"2020-08-02","new_cases":-5,"new_deaths":1,"total_cases":500,"total_deaths":20,"total_recovered":100,"active_cases":380}
{"country":"Egypt","date":"2020-13-45","new_cases":1,"new_deaths":0,"total_cases":1,"total_deaths":0,"total_recovered":0,"active_cases":1}
{"date":"2020-08-01","new_cases":1}
{"country":"Diamond Princess","date":"2020-09-01","new_cases":1,"new_deaths":0,"total_cases":700,"total_deaths":10,"total_recovered":600,"active_cases":90}
this is not json
'@ | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic covid-data
```

Expected: the first two records reach `covid-cleaned` (`China`, and France with its `null`
values); the other five reach `covid-invalid`.

Read a topic (the `TimeoutException` printed at the end is expected, it is the
`--timeout-ms` timeout):

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic covid-cleaned --from-beginning --timeout-ms 8000
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic covid-invalid --from-beginning --timeout-ms 8000
```

Check that NiFi has read everything (`LAG` must be 0):

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group nifi-covid-etl
```

With the real producer (Python 3.10/3.11, see Troubleshooting):

```bash
py producer/producer.py data/covid_19_data.csv 2020-02-01 2020-02-20
```

### Test results (executed on 2026-11-28)

| Test | Result |
|---|---|
| NiFi starts and joins Kafka (consumer group `nifi-covid-etl` appears) | passed |
| Valid record reaches `covid-cleaned` unchanged | passed |
| `null` numbers stay `null` | passed (France record) |
| Missing `country` → `covid-invalid` | passed |
| Invalid date `2020-13-45` → `covid-invalid` (parse failure) | passed |
| Text that is not JSON → `covid-invalid` | passed |
| Negative number → `covid-invalid` | passed |
| Non-country (`Diamond Princess`) → `covid-invalid` | passed |
| Name standardisation | passed for `Mainland China`, `The Bahamas`, `('St. Martin',)`; the other table entries are configured but not individually tested |
| Real producer, 2020-02-01 to 2020-02-20 | 620 records sent; `LAG` 0; 606 in `covid-cleaned`, 14 `Others` rows in `covid-invalid`; no record lost |

### Not tested

- Full dataset (about 87,000 records).
- Reading `covid-cleaned` from Spark (Member 5).
- Behaviour when Kafka is unavailable while publishing.
- Importing `covid-etl-flow.json` into a fresh NiFi instance.

---

## 7. Known limitations

1. **Duplicate rows for China.** The dataset has `Mainland China` (all provinces) and also
   `China` (one placeholder row `Unknown`, all zeros) on the same days. The producer
   aggregates them separately and NiFi then maps both to `China`, so `covid-cleaned` holds
   **two messages for the same `(country, date)`**: the real one and one with zeros. It
   happened on all 20 tested days and only for China. NiFi does not merge them. Options:
   the producer standardises names before aggregating (Member 1), or the consumers
   (Spark / PostgreSQL) keep the maximum per `(country, date)`. To be agreed with the team.
2. **Publish failures.** `failure` of `PublishKafka` goes to `invalid-log`, and from there
   to `covid-invalid`. A valid record that could not be published would therefore be
   stored as invalid. This is a temporary design.
3. **Rules are not yet confirmed by Member 4** (section 5).
4. `kafka-python` 3.x cannot connect to Kafka in this project; the producer needs
   `kafka-python>=2.0.2,<3`.

---

## 8. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Browser: `ERR_TIMED_OUT`, or curl: `400 Invalid SNI` | Open `https://localhost:8443/nifi` (not the IP). Wait until the log shows NiFi has started. Try a private window |
| `docker compose up` fails: container name `nifi` already in use | An old container exists. `docker ps -a`, check it, then `docker rm -f nifi` |
| Consumer group `nifi-covid-etl` does not exist / `Out` stays 0 | NiFi is not connected. Check the bulletin board (☰ ▸ Bulletin Board) and `Kafka3ConnectionService` (Enabled, `kafka:29092`, `PLAINTEXT`) |
| Processor shows ⚠ | Hover over it. Usually a relationship is not connected or terminated, or a Controller Service is disabled |
| Controller Service properties are read-only | Disable the service first, edit, then enable it |
| Topics are gone after cleaning | Recreate them (section 6) and delete the old consumer group: `kafka-consumer-groups.sh ... --delete --group nifi-covid-etl` |
| Same record appears twice in `covid-cleaned` | The test command was sent twice, or the dataset duplicate described in limitation 1 |
| `py producer/producer.py`: `No module named pandas` | `python` resolves to the MSYS2 Python (no pip). Use the `py` launcher and `py -m pip install -r producer/requirements.txt` |
| Producer: `Unable to bootstrap from localhost:9092` while the port is open | `kafka-python` 3.x. Install `py -m pip install "kafka-python<3"` |
