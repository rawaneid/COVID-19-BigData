
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "producer"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import producer                                   # Member 1's code
import test_rules as rules                        # our rules (R1..R14)
import test_integration as integ                  # country name table used by NiFi

# What each rule means for the PRODUCER output:
#   R9 / R10 are NiFi's job (reject non-countries, standardise names), so the producer is
#   expected to send them. Every other rule should never be broken by the producer.
NIFI_HANDLES = {"R9", "R10"}
# R12..R14 are consistency flags: they point at inconsistent numbers in the SOURCE data,
# the producer did not create them. They are reported but do not fail the run.
SOURCE_FLAGS = {"R12", "R13", "R14"}
EXAMPLES = 3


def main():
    csv_path = sys.argv[1] if len(sys.argv) > 1 else str(ROOT / "data" / "covid_19_data.csv")
    print(f"reading {csv_path} ...")
    df = producer.clean(producer.load_raw(csv_path))

    total, per_rule, examples = 0, Counter(), defaultdict(list)
    seen, dup_after_nifi, dup_pairs = {}, [], []
    countries = set()
    null_counts = Counter()
    fields = ["new_cases", "new_deaths", "total_cases", "total_deaths", "total_recovered", "active_cases"]

    for _, messages in producer.iter_daily_batches(df):
        for m in messages:
            record = json.loads(producer.serialize(m)[1])        # exactly what Kafka would receive
            total += 1
            countries.add(record["country"])
            for f in fields:
                null_counts[f] += record[f] is None
            for rule in rules.violated_rules(record):
                per_rule[rule] += 1
                if len(examples[rule]) < EXAMPLES:
                    examples[rule].append(record)
            key = (integ.ALIASES.get(record["country"], record["country"]), record["date"])
            if key in seen:
                dup_after_nifi.append(key)
                dup_pairs.append((seen[key], record))
            else:
                seen[key] = record

    print(f"\nmessages the producer would send: {total}")
    print(f"distinct countries: {len(countries)}")
    print("\nnull values per field (null = unknown, expected):")
    for f in fields:
        print(f"  {f:16} {null_counts[f]:7} ({null_counts[f] / total:.1%})")

    print("\nrule violations in the producer output:")
    unexpected = 0
    if not per_rule:
        print("  none")
    for rule in sorted(per_rule):
        if rule in NIFI_HANDLES:
            who = "handled by NiFi (expected)"
        elif rule in SOURCE_FLAGS:
            who = "FLAG: inconsistent numbers in the source data"
        else:
            who, unexpected = "UNEXPECTED", unexpected + 1
        print(f"  {rule}: {per_rule[rule]} messages - {who}")
        for ex in examples[rule]:
            print(f"      e.g. {json.dumps(ex)}")

    print(f"\nduplicate (country, date) AFTER NiFi standardises names: {len(dup_after_nifi)}")
    if dup_after_nifi:
        by_country = Counter(c for c, _ in dup_after_nifi)
        print("  countries affected:", dict(by_country))
        print("  first examples:", dup_after_nifi[:3])
        print("\n  both messages of each duplicate (China: first 2 only, other countries: all):")
        china_shown = 0
        for first, second in dup_pairs:
            if second["country"] == "Mainland China" or first["country"] == "Mainland China" or "China" in (first["country"], second["country"]):
                china_shown += 1
                if china_shown > 2:
                    continue
            print("    A:", json.dumps(first))
            print("    B:", json.dumps(second))
            print()

    print("\nRESULT:", "OK, no unexpected violation" if not unexpected else f"{unexpected} rule(s) broken by the producer")
    sys.exit(1 if unexpected else 0)


if __name__ == "__main__":
    main()