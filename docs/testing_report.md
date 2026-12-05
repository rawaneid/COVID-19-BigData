# Testing Report

Owner: Member 4. Executed on 2026-12-03.

## 1. Scope

| Area | Tested | How |
|---|---|---|
| JSON schema and data quality rules (offline) | yes | `tests/test_rules.py` |
| Python/Kafka -> NiFi -> Kafka (integration) | yes, with hand-written records | `tests/test_integration.py` |
| Messages the producer would send for the real CSV (87,281, offline, no Kafka) | yes | `tests/validate_producer_output.py` |
| Real producer sending the full dataset through Kafka and NiFi | **no** | not part of this report |
| Spark reading `covid-cleaned`, PostgreSQL, Dashboard | **no** | other members |
| Behaviour when Kafka is down | **no** | |

## 2. Environment

Docker Compose from the repository: Kafka (`apache/kafka:3.9.1`, topics `covid-data`,
`covid-cleaned`, `covid-invalid`, 3 partitions each) and NiFi (`apache/nifi`) with the process
group `covid-etl-flow`. All NiFi processors were running and the consumer group
`nifi-covid-etl` had `LAG = 0` after the test.

## 3. Test A: schema and rules (offline)

`py tests/test_rules.py` checks 6 valid records, 21 invalid records and one duplicate case
against `docs/data_schema.json` and the rules R1 to R14.

**Result: 28 of 28 checks passed.**

This test only proves that the schema and the rules are written correctly. It does not prove
that NiFi applies them (see Test B).

## 4. Test B: integration

`py tests/test_integration.py` sends 27 records (6 valid, 21 invalid) from `tests/samples/` to
`covid-data`, then reads `covid-cleaned` and `covid-invalid` and compares the destination of
each record with the expected one. "?" means the behaviour was not documented before the test.

All 27 records were found: 15 in `covid-cleaned` and 12 in `covid-invalid`. Nothing was lost.

| Result | Expected | Actual | Case | Rule |
|---|---|---|---|---|
| PASS | cleaned | cleaned | full record | |
| PASS | cleaned | cleaned | unknown values stay `null` | R8 |
| PASS | cleaned | cleaned | only required fields | |
| PASS | cleaned | cleaned | zero new cases | |
| PASS | cleaned | cleaned | first day of a country | |
| PASS | cleaned | cleaned | territory (Hong Kong) | D2 |
| PASS | invalid | invalid | text that is not JSON | R1 |
| PASS | invalid | invalid | missing country | R2 |
| PASS | invalid | invalid | missing date | R2 |
| INFO | ? | **cleaned** | empty country `""` | R3 |
| INFO | ? | **cleaned** | leading space in country | R3 |
| PASS | invalid | invalid | impossible date `2020-13-45` | R4 |
| INFO | ? | invalid | date `05/01/2020` | R4 |
| PASS | invalid | invalid | text in a number field | R5 |
| INFO | ? | invalid | decimal `1.5` in a number field | R5 |
| **FAIL** | invalid | **cleaned** | unknown extra field | R6 |
| PASS | invalid | invalid | negative `new_cases` | R7 |
| PASS | invalid | invalid | negative `total_deaths` | R7 |
| PASS | invalid | invalid | `Diamond Princess` | R9 |
| PASS | invalid | invalid | `Others` | R9 |
| PASS | invalid | invalid | `MS Zaandam` | R9 |
| PASS | cleaned | cleaned | `Mainland China` becomes `China` | R10 |
| PASS | cleaned | cleaned | `The Bahamas` becomes `Bahamas` | R10 |
| PASS | cleaned | cleaned | `total_deaths > total_cases` (not enforced) | R12 |
| PASS | cleaned | cleaned | `new_cases > total_cases` (not enforced) | R13 |
| PASS | cleaned | cleaned | date before 2020-01-22 (not enforced) | R14 |
| PASS | cleaned | cleaned | date after 2021-05-29 (not enforced) | R14 |

**Summary: 26 of 27 as expected, 1 failed, 4 observed (INFO).**

## 5. Test C: producer output on the real dataset

`py tests/validate_producer_output.py` runs the producer's own functions (`load_raw`, `clean`,
`iter_daily_batches`) on `data/covid_19_data.csv` and checks every message against the schema and
the rules. Kafka is not used.

| Item | Result |
|---|---|
| Messages | 87,281 |
| Distinct countries | 228 |
| R1 to R7 violations (schema, date, type, negative) | **0** |
| R9 (non-countries such as `Others`) | 905 messages, NiFi rejects them (expected) |
| R10 (alternative country names) | 1,840 messages, NiFi standardises them (expected) |
| R12 `total_deaths > total_cases` | 1 message: Sudan 2020-03-13 has 0 cases and 1 death. The error is in the source file |
| `null` values | `new_cases` 0.4%, `new_deaths` 0.4%, `total_cases` 0.0%, `total_deaths` 0.0%, `total_recovered` 1.4%, `active_cases` 3.4% |

**Duplicates after NiFi standardises country names: 63 `(country, date)` pairs.** Two messages
reach `covid-cleaned` for the same country and day.

| Country | Days | What the two messages look like |
|---|---|---|
| China | 48 | `Mainland China` has the real data, `China` is an all-zero placeholder (documented by Member 3) |
| Republic of the Congo | 6 | 5 days: one message is all zeros. 1 day (2020-03-16): same totals |
| Gambia | 4 | one message is all zeros |
| Bahamas | 3 | one message is all zeros |
| Ireland | 1 | 2020-03-08: totals 19 and 21, both real and different |
| Cabo Verde | 1 | 2020-03-21: totals 3 and 1, both real and different |

Adding the two messages would be wrong for Ireland (40 instead of 21) and Cabo Verde (4 instead of 3).
Keeping the message with the larger `total_cases` is correct in all three situations (zeros, equal
values, different values), because the totals are cumulative.

## 6. Issues found

| ID | Issue | Severity | Owner | Status |
|---|---|---|---|---|
| I1 | A record with an **empty country** (`""`) reaches `covid-cleaned`. It would appear as a country with no name in Spark and the Dashboard. | High | Member 3 | Open |
| I2 | A record with an **unknown extra field** is accepted and the field is silently removed. `nifi/README.md` says such records are rejected (R6). | Medium | Member 3 | Open: reject the record, or change the documented rule |
| I3 | NiFi does **not trim spaces** in `country`: `" Azerbaijan"` reaches `covid-cleaned` unchanged. Only the producer trims. Without the producer, `Azerbaijan` and `" Azerbaijan"` would be two countries. | Low | Member 3 / Member 1 | Open: document that trimming is the producer's job, or trim in NiFi |
| I4 | **63 duplicate `(country, date)` pairs** after NiFi standardises names (China 48, Republic of the Congo 6, Gambia 4, Bahamas 3, Ireland 1, Cabo Verde 1). Reproduced with the real data (Test C). Values must not be added together. Proposed rule: keep the message with the larger `total_cases`. | Medium | Member 5 (Spark) and Member 6 (primary key `(country, date)`) | Open: to be agreed |
| I5 | `covid-invalid` stores **several records in one Kafka message**, one per line. A consumer of this topic must split the message by line. | Info | Member 3 | Document |
| I6 | When NiFi writes a record that had only the required fields, the missing numeric fields are added as `null`. Expected and compatible with the schema. | Info | none | Closed |
| I7 | Sudan 2020-03-13: `total_deaths` (1) is larger than `total_cases` (0). The error is in the source data. One message. | Low | none | Documented, record kept |

## 7. Not tested

- Sending the full dataset (87,281 records) through Kafka and NiFi. Only the producer output was checked offline (Test C).
- A valid record that fails to publish while Kafka is down (it would go to `covid-invalid`, see `nifi/README.md`).
- Reading `covid-cleaned` from Spark and writing to PostgreSQL.
- Rules R12, R13 and R14 are only detected by the tests. No component blocks them.

## 8. Conclusion

The pipeline from the producer side to `covid-cleaned` and `covid-invalid` works: no record was
lost and 26 of 27 records ended up where the rules say. The invalid-record handling works for
bad JSON, missing fields, impossible dates, wrong types, negative numbers and non-countries.
Two gaps need action by Member 3 (I1, I2). The producer output for the real dataset has no schema
violation, but 63 duplicate `(country, date)` pairs must be removed downstream (I4). The
full-dataset run through Kafka and NiFi and the Spark/PostgreSQL parts remain to be tested.