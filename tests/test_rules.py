
import json
import sys
from pathlib import Path

from jsonschema import Draft7Validator, FormatChecker

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = json.loads((ROOT / "docs" / "data_schema.json").read_text(encoding="utf-8"))
SAMPLES = Path(__file__).resolve().parent / "samples"
VALIDATOR = Draft7Validator(SCHEMA, format_checker=FormatChecker())

NON_COUNTRIES = {"Diamond Princess", "MS Zaandam", "Others"}                       # R9
ALIASES = {                                                                          # R10
    "Mainland China", "Bahamas, The", "The Bahamas", "Gambia, The", "The Gambia",
    "Republic of Ireland", "Congo (Brazzaville)", "Cape Verde", "East Timor",
    "Holy See", "occupied Palestinian territory", "West Bank and Gaza", "('St. Martin',)",
}
DATE_MIN, DATE_MAX = "2020-01-22", "2021-05-29"                                      # R14 (ISO strings sort correctly)


def schema_rules(error):
    """Map a jsonschema error to a rule id."""
    field = error.path[-1] if error.path else None
    if error.validator == "required":
        return "R2"
    if error.validator == "additionalProperties":
        return "R6"
    if error.validator == "minimum":
        return "R7"
    if error.validator == "type":
        return "R4" if field == "date" else "R5"
    if field == "date":
        return "R4"
    if field == "country":
        return "R3"
    return "SCHEMA"


def violated_rules(record):
    """Return the set of rule ids that this record breaks."""
    rules = {schema_rules(e) for e in VALIDATOR.iter_errors(record)}
    country = record.get("country")
    if country in NON_COUNTRIES:
        rules.add("R9")
    if country in ALIASES:
        rules.add("R10")
    tc, td, nc = record.get("total_cases"), record.get("total_deaths"), record.get("new_cases")
    if tc is not None and td is not None and td > tc:
        rules.add("R12")
    if tc is not None and nc is not None and nc > tc:
        rules.add("R13")
    d = record.get("date")
    if isinstance(d, str) and len(d) == 10 and d[4] == "-" and not (DATE_MIN <= d <= DATE_MAX):
        rules.add("R14")
    return rules


def duplicate_keys(records):
    """LIMITATION: (country, date) pairs that appear more than once."""
    seen, dup = set(), set()
    for r in records:
        key = (r.get("country"), r.get("date"))
        (dup if key in seen else seen).add(key)
    return dup


def main():
    valid = json.loads((SAMPLES / "valid_records.json").read_text(encoding="utf-8"))
    invalid = json.loads((SAMPLES / "invalid_records.json").read_text(encoding="utf-8"))
    failed = 0

    for case in valid:
        rules = violated_rules(case["record"])
        ok = not rules
        failed += not ok
        print("PASS" if ok else "FAIL", "| valid  |", case["name"], "" if ok else f"-> broke {sorted(rules)}")

    for case in invalid:
        if "raw" in case:                      # R1
            try:
                json.loads(case["raw"])
                rules = set()
            except json.JSONDecodeError:
                rules = {"R1"}
        else:
            rules = violated_rules(case["record"])
        ok = case["expected_rule"] in rules
        failed += not ok
        print("PASS" if ok else "FAIL", "| invalid |", case["name"],
              f"-> expected {case['expected_rule']}, found {sorted(rules)}")

    batch = [c["record"] for c in valid] + [{"country": "Egypt", "date": "2020-03-01"}]
    ok = duplicate_keys(batch) == {("Egypt", "2020-03-01")}
    failed += not ok
    print("PASS" if ok else "FAIL", "| batch   | LIMITATION duplicate (country, date) detected")

    total = len(valid) + len(invalid) + 1
    print(f"\n{total - failed}/{total} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
