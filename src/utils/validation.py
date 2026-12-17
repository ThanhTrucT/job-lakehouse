import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "schemas" / "raw_job.schema.json"


def load_validator() -> Draft202012Validator:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def split_valid_invalid(records: list[dict]) -> tuple[list[dict], list[dict]]:
    """Tách bản ghi hợp lệ và không hợp lệ (kèm lý do lỗi)."""
    validator = load_validator()
    valid, invalid = [], []
    for rec in records:
        errors = [
            f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}"
            for e in validator.iter_errors(rec)
        ]
        if errors:
            invalid.append({"record": rec, "errors": errors})
        else:
            valid.append(rec)
    return valid, invalid
