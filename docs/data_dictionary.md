# Data Dictionary

Owner: Member 4. This file describes every field in the project, from the raw CSV to the
JSON message that Spark reads.

## 1. Raw dataset (`data/covid_19_data.csv`)

Source: Kaggle "Novel Corona Virus 2019 Dataset" (Johns Hopkins CSSE data).
306,429 rows, 2020-01-22 to 2021-05-29. One row per province/state per country per day.

| Column | Type | Nulls | Description |
|---|---|---|---|
| `SNo` | int | 0 | Row number. Not used. |
| `ObservationDate` | text `MM/DD/YYYY` | 0 | Day of the observation. Stored as text, must be parsed (string sorting gives wrong min/max). |
| `Province/State` | text | 78,103 (about 25%) | Region inside a country. Empty for countries without regions. |
| `Country/Region` | text | 0 | Country name. Contains spelling variants, stray spaces and non-countries (see data quality rules). |
| `Last Update` | text | 0 | Source timestamp. Not used. |
| `Confirmed` | float | 0 | **Cumulative** confirmed cases. |
| `Deaths` | float | 0 | **Cumulative** deaths. |
| `Recovered` | float | 0 | **Cumulative** recoveries. A value of 0 often means "not reported". |

Known problems in the raw file: 5 duplicate (date, province, country) rows, 3 rows with
negative values (1 negative `Confirmed`, 2 negative `Deaths`, 2 negative `Recovered`).

## 2. JSON message (topics `covid-data` and `covid-cleaned`)

One message per (country, date). The producer sums provinces into one row per country per day.
The key of the Kafka message is the country.

| Field | JSON type | Nullable | Required | Rule | Description |
|---|---|---|---|---|---|
| `country` | string | no | yes | non-empty, trimmed, standardised name | Country name. |
| `date` | string `YYYY-MM-DD` | no | yes | valid calendar date | Day of the observation. |
| `new_cases` | integer | yes | optional | `>= 0` | Cases added that day (today's total minus yesterday's). `null` for a country's first day, after a gap in dates, or after a source correction. |
| `new_deaths` | integer | yes | optional | `>= 0` | Deaths added that day. Same `null` rules as `new_cases`. |
| `total_cases` | integer | yes | optional | `>= 0` | Cumulative confirmed cases. |
| `total_deaths` | integer | yes | optional | `>= 0` | Cumulative deaths. |
| `total_recovered` | integer | yes | optional | `>= 0` | Cumulative recoveries. `null` when the country does not report them. |
| `active_cases` | integer | yes | optional | `>= 0` | `total_cases - total_deaths - total_recovered`. `null` if any part is unknown or the result is negative. |

`null` means "unknown", never "zero". No extra fields are allowed.

Example:

```json
{"country": "Afghanistan", "date": "2021-05-28", "new_cases": 764, "new_deaths": 12,
 "total_cases": 69130, "total_deaths": 2881, "total_recovered": 57119, "active_cases": 9130}
```

## 3. Topics

| Topic | Content | Written by |
|---|---|---|
| `covid-data` | raw messages, format above | Python producer |
| `covid-cleaned` | valid messages after ETL | NiFi |
| `covid-invalid` | rejected messages | NiFi |
