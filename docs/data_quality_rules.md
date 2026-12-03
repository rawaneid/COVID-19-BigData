# Data Quality Rules

Owner: Member 4. These rules are shared by all components. The field definitions are in
`docs/data_dictionary.md` and the machine-readable schema is `docs/data_schema.json`.

**Principle:** an unknown value is `null`, never `0`. A record that breaks a rule is sent to
`covid-invalid`, never silently dropped.

Status column: **Enforced** = already implemented. **Test only** = checked by our tests, not
blocked by any component. **Proposed** = needs agreement from the team.

## 1. Rules

| ID | Case | Rule | Where | Destination | Status |
|---|---|---|---|---|---|
| R1 | Text that is not valid JSON | Reject | NiFi `ConsumeKafka` | `covid-invalid` | Enforced |
| R2 | Missing `country` or `date` | Reject | NiFi `ValidateRecord` | `covid-invalid` | Enforced |
| R3 | Empty `country`, or spaces at its start or end | Producer trims spaces; empty is rejected | Producer, NiFi | `covid-invalid` | Enforced |
| R4 | Invalid date (e.g. `2020-13-45`, `05/01/2020`) | Reject | NiFi (reader cannot parse) | `covid-invalid` | Enforced |
| R5 | Wrong type (text or decimal in a number field) | Reject | NiFi `ValidateRecord` | `covid-invalid` | Enforced |
| R6 | Unknown extra field | Reject | NiFi `ValidateRecord` | `covid-invalid` | Enforced |
| R7 | Negative number | Producer turns it into `null`; NiFi rejects any that still arrives | Producer, NiFi `QueryRecord` | `covid-invalid` | Enforced |
| R8 | Missing / unknown number | Keep as `null`, never replace with `0` | all | `covid-cleaned` | Enforced |
| R9 | Not a country: `Diamond Princess`, `MS Zaandam`, `Others` | Reject | NiFi `QueryRecord` | `covid-invalid` | Enforced |
| R10 | Alternative country spelling | Standardise (table in section 2) | NiFi `LookupRecord` | `covid-cleaned` | Enforced |
| R11 | Duplicate row in the raw file (same date, province, country) | Keep the row with the largest `Confirmed` | Producer | n/a | Enforced |
| R12 | `total_deaths > total_cases` | Flag as inconsistent | Tests | report | Test only |
| R14 | `new_cases > total_cases` | Flag as inconsistent | Tests | report | Test only |
| R15 | `date` outside 2020-01-22 .. 2021-05-29 (dataset range) | Flag as suspicious | Tests | report | Test only |

## 2. Country name standardisation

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

Left unchanged on purpose: `US`, `UK`, `Burma`, `Czech Republic`, `Ivory Coast`.
