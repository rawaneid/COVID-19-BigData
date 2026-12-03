"""Member 4 - integration test: Python samples -> Kafka -> NiFi -> Kafka.

Sends every record from tests/samples to topic `covid-data`, waits for NiFi, then reads
`covid-cleaned` and `covid-invalid` and compares where each record ended up with where
it should end up (field "nifi_expected" in the sample files).

Needs: docker compose up -d, the 3 topics, and the NiFi flow running.
Run from the repository root:   py tests/test_integration.py
"""
import json
import subprocess
import sys
import time
from pathlib import Path

SAMPLES = Path(__file__).resolve().parent / "samples"
BIN = "/opt/kafka/bin"
BOOTSTRAP = "kafka:29092"
ALIASES = {
    "Mainland China": "China", "Bahamas, The": "Bahamas", "The Bahamas": "Bahamas",
    "Gambia, The": "Gambia", "The Gambia": "Gambia", "Republic of Ireland": "Ireland",
    "Congo (Brazzaville)": "Republic of the Congo", "Cape Verde": "Cabo Verde",
    "East Timor": "Timor-Leste", "Holy See": "Vatican City",
    "occupied Palestinian territory": "Palestine", "West Bank and Gaza": "Palestine",
    "('St. Martin',)": "St. Martin",
}


def docker(args, stdin=None):
    return subprocess.run(["docker", "exec"] + (["-i"] if stdin is not None else []) + ["kafka"] + args,
                          input=stdin, capture_output=True, text=True, encoding="utf-8")


def identity(text, rename=False):
    """(country, date) of a JSON record, or the raw text when it is not a JSON object."""
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            country = obj.get("country")
            if rename:
                country = ALIASES.get(country, country)
            return (country, obj.get("date"))
    except json.JSONDecodeError:
        pass
    return text.strip()


def load_cases():
    cases = []
    for fname in ("valid_records.json", "invalid_records.json"):
        for c in json.loads((SAMPLES / fname).read_text(encoding="utf-8")):
            line = c["raw"] if "raw" in c else json.dumps(c["record"], ensure_ascii=False)
            cases.append({"name": c["name"], "line": line, "expected": c["nifi_expected"]})
    return cases


def parse_console_output(text, since_ms):
    """Identities of the records in the console-consumer output that were written after `since_ms`.

    One Kafka message can hold several records on several lines (NiFi batches rejected
    records), and the value can start on the line after the key. So: a line starting with
    `CreateTime:` opens a message (timestamp, key, maybe the first value); every other line
    is a value line of the current message. One value line = one record."""
    found, ts = [], None
    for row in text.splitlines():
        row = row.rstrip("\r")
        if row.startswith(("[20", "org.apache", "Processed a total")):
            continue
        if row.startswith("CreateTime:"):
            parts = row.split("\t", 2)
            ts = int(parts[0].split(":")[1])
            value = parts[2] if len(parts) == 3 else ""
        else:
            value = row
        if ts is not None and ts >= since_ms and value.strip():
            found.append(identity(value))
    return found


def read_topic(topic, since_ms):
    """Records written to `topic` after `since_ms`."""
    out = docker([f"{BIN}/kafka-console-consumer.sh", "--bootstrap-server", BOOTSTRAP, "--topic", topic,
                  "--from-beginning", "--timeout-ms", "8000",
                  "--property", "print.timestamp=true", "--property", "print.key=true"])
    return parse_console_output(out.stdout, since_ms)


def main():
    cases = load_cases()
    clock = docker(["date", "+%s"])
    if clock.returncode != 0:
        sys.exit("Cannot reach the kafka container. Is `docker compose up -d` running?\n" + clock.stderr)
    start_ms = int(clock.stdout.strip()) * 1000 - 2000

    sent = docker([f"{BIN}/kafka-console-producer.sh", "--bootstrap-server", BOOTSTRAP, "--topic", "covid-data"],
                  stdin="\n".join(c["line"] for c in cases) + "\n")
    if sent.returncode != 0:
        sys.exit("Sending failed:\n" + sent.stderr)
    print(f"sent {len(cases)} records to covid-data, waiting for NiFi...")

    for attempt in range(1, 7):
        cleaned, invalid = read_topic("covid-cleaned", start_ms), read_topic("covid-invalid", start_ms)
        got = sum(1 for c in cases if identity(c["line"], True) in cleaned or identity(c["line"]) in invalid)
        print(f"  attempt {attempt}: {got}/{len(cases)} records found")
        if got == len(cases):
            break
        time.sleep(5)

    failed = 0
    print(f"\n{'result':8} | {'expected':8} | {'actual':8} | case")
    for c in cases:
        in_cleaned = identity(c["line"], rename=True) in cleaned
        in_invalid = identity(c["line"]) in invalid
        actual = "both" if in_cleaned and in_invalid else "cleaned" if in_cleaned else "invalid" if in_invalid else "MISSING"
        if c["expected"] == "?":
            result = "INFO"
        elif actual == c["expected"]:
            result = "PASS"
        else:
            result, failed = "FAIL", failed + 1
        print(f"{result:8} | {c['expected']:8} | {actual:8} | {c['name']}")
    print(f"\n{len(cases) - failed} of {len(cases)} as expected ({failed} failed). INFO = behaviour was not documented, now observed.")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()