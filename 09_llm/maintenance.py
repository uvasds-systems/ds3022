"""Extract structured fields from free-text maintenance requests with a local Docker Model Runner model and store results in DuckDB."""

import csv
import json
import os

import duckdb
import httpx

API_URL = "http://127.0.0.1:12434/engines/v1/chat/completions"
DEFAULT_MODEL = "ai/llama3.2"
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CSV = os.path.join(HERE, "maintenance_requests.csv")
DEFAULT_DB = os.path.join(HERE, "maintenance.duckdb")

CATEGORIES = ("plumbing", "electrical", "appliance", "hvac", "pest", "security", "other")
URGENCIES = ("low", "medium", "high")
# The building has floors 1-6 with units A-D. Anything else is not a real unit.
VALID_UNITS = {f"{floor}{letter}" for floor in range(1, 7) for letter in "ABCD"}

SYSTEM_PROMPT = f"""You extract fields from apartment maintenance requests.
Reply with only a JSON object with exactly these keys:
- "unit": the apartment unit exactly as written in the message (floor number + letter), or null if the message names no unit
- "category": one of {", ".join(CATEGORIES)}
- "urgency": one of {", ".join(URGENCIES)}
- "summary": a short English description of the problem, at most 10 words

Urgency guide: high = safety risk or active damage (gas, flooding, no heat, sparks, someone trapped);
medium = something broken that affects daily living; low = minor issue or not a maintenance problem.
Use category "other" for anything that is not a repair (rent, parking, noise, packages, thanks)."""

# JSON schema sent with each request. The server constrains generation to match it, which
# guarantees valid JSON, the right keys, and allowed category/urgency values. It cannot check
# business rules (does the unit exist?), so validate() still runs on every response.
RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "unit": {"type": ["string", "null"]},
        "category": {"type": "string", "enum": list(CATEGORIES)},
        "urgency": {"type": "string", "enum": list(URGENCIES)},
        "summary": {"type": "string"},
    },
    "required": ["unit", "category", "urgency", "summary"],
    "additionalProperties": False,
}


def validate(fields: dict) -> dict:
    """Check the model's JSON against the schema. Return cleaned fields or raise ValueError."""
    if not isinstance(fields, dict):
        raise ValueError(f"expected a JSON object, got {type(fields).__name__}")
    if set(fields) != {"unit", "category", "urgency", "summary"}:
        raise ValueError(f"wrong keys: {sorted(fields)}")
    unit = fields["unit"]
    if unit is not None:
        unit = str(unit).strip().upper()
        if unit not in VALID_UNITS:
            raise ValueError(f"unit {unit!r} does not exist in this building")
    category = str(fields["category"]).strip().lower()
    if category not in CATEGORIES:
        raise ValueError(f"category {category!r} not in {CATEGORIES}")
    urgency = str(fields["urgency"]).strip().lower()
    if urgency not in URGENCIES:
        raise ValueError(f"urgency {urgency!r} not in {URGENCIES}")
    summary = str(fields["summary"]).strip()
    if not summary:
        raise ValueError("summary is empty")
    return {"unit": unit, "category": category, "urgency": urgency, "summary": summary}


def extract(client: httpx.Client, model: str, text: str, show_payload: bool = False) -> tuple[dict | None, str | None]:
    """Ask the model for JSON fields. On invalid output, retry once with the error fed back.
    Returns (fields, None) on success or (None, error message) if both attempts fail."""
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": text},
    ]
    error = None
    for attempt in range(2):
        payload = {
            "model": model,
            "temperature": 0,
            # json_schema is enforced by Model Runner; the looser {"type": "json_object"} is ignored.
            "response_format": {"type": "json_schema",
                                "json_schema": {"name": "maintenance_request", "strict": True,
                                                "schema": RESPONSE_SCHEMA}},
            "messages": messages,
        }
        if show_payload and attempt == 0:
            print(f"POST {API_URL}\n{json.dumps(payload, indent=2, ensure_ascii=False)}\n")
        resp = client.post(API_URL, json=payload)
        resp.raise_for_status()
        answer = resp.json()["choices"][0]["message"]["content"]
        try:
            return validate(json.loads(answer)), None
        except (json.JSONDecodeError, ValueError) as e:
            # Treat model output as untrusted input: report it, then give the model one chance to correct itself.
            error = str(e)
            print(f"  attempt {attempt + 1} invalid: {error}")
            messages += [
                {"role": "assistant", "content": answer},
                {"role": "user", "content": f"That response was invalid: {error}. Reply again with corrected JSON only."},
            ]
    return None, error


def main() -> None:
    with open(DEFAULT_CSV, newline="", encoding="utf-8") as f:
        records = list(csv.DictReader(f))

    rows = []
    with httpx.Client(timeout=120) as client:
        for i, rec in enumerate(records):
            try:
                fields, error = extract(client, DEFAULT_MODEL, rec["message"], show_payload=(i == 0))
            except httpx.HTTPError as e:
                fields, error = None, f"HTTP error: {e}"
            if fields is None:
                # Keep the row so failures are visible in the table, with NULL extracted fields.
                fields = dict.fromkeys(("unit", "category", "urgency", "summary"))
            print(f"{rec['request_id']}: {fields['unit']} | {fields['category']} | {fields['urgency']} | {fields['summary']}"
                  + (f"  [FAILED: {error}]" if error and fields["category"] is None else ""))
            rows.append((int(rec["request_id"]), rec["submitted_at"], rec["tenant_name"], rec["message"],
                         fields["unit"], fields["category"], fields["urgency"], fields["summary"],
                         None if fields["category"] else error))

    # Constraints in the table are a second line of defense behind validate().
    con = duckdb.connect(DEFAULT_DB)
    con.execute(f"""
        CREATE OR REPLACE TABLE requests (
            request_id INTEGER PRIMARY KEY,
            submitted_at TIMESTAMP,
            tenant_name VARCHAR,
            message VARCHAR,
            unit VARCHAR,
            category VARCHAR CHECK (category IN {CATEGORIES}),
            urgency VARCHAR CHECK (urgency IN {URGENCIES}),
            summary VARCHAR,
            extraction_error VARCHAR
        )
    """)
    con.executemany("INSERT INTO requests VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

    # Example downstream query: open work by urgency and category.
    print()
    con.sql("""
        SELECT urgency, category, count(*) AS n
        FROM requests
        WHERE category IS NOT NULL
        GROUP BY urgency, category
        ORDER BY CASE urgency WHEN 'high' THEN 1 WHEN 'medium' THEN 2 ELSE 3 END, n DESC
    """).show()
    con.close()
    print(f"Wrote {len(rows)} rows to {DEFAULT_DB} (table: requests)")


if __name__ == "__main__":
    main()
