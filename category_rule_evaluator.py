import json
import operator
import re
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from itertools import groupby

from deltalake import DeltaTable


Predicate = Callable[[dict], bool]
COMPARISONS = {
    "eq": operator.eq, "ne": operator.ne, "lt": operator.lt,
    "lte": operator.le, "gt": operator.gt, "gte": operator.ge,
    "in": lambda actual, expected: actual in expected,
    "contains": lambda actual, expected: expected in actual,
    "starts_with": str.startswith, "ends_with": str.endswith,
}
TEXT_MATCHES = {"contains", "starts_with", "ends_with"}


class InferenceRequired(ValueError):
    pass


def compile_condition(expression: dict) -> Predicate:
    if "all" in expression:
        children = [compile_condition(child) for child in expression["all"]]
        return lambda row: all(child(row) for child in children)
    if "any" in expression:
        children = [compile_condition(child) for child in expression["any"]]
        return lambda row: any(child(row) for child in children)
    if "not" in expression:
        child = compile_condition(expression["not"])
        return lambda row: not child(row)

    field, operation = expression["field"], expression["op"]
    if operation in {"infer", "semantic_similarity"}:
        raise InferenceRequired
    if operation == "is_null":
        return lambda row: row[field] is None
    if operation == "is_not_null":
        return lambda row: row[field] is not None

    value = expression["value"]
    case_sensitive = expression.get("case_sensitive", operation not in TEXT_MATCHES)
    if operation == "regex":
        pattern = re.compile(value, 0 if case_sensitive else re.IGNORECASE)
        return lambda row: row[field] is not None and pattern.search(row[field]) is not None

    convert = {
        "amount": Decimal, "balance": Decimal,
        "operation_date": date.fromisoformat, "value_date": date.fromisoformat,
    }.get(field, str if case_sensitive else str.casefold)
    expected = {convert(item) for item in value} if operation == "in" else convert(value)
    compare = COMPARISONS[operation]

    def matches(row: dict) -> bool:
        actual = row[field]
        if actual is None:
            return False
        if expression.get("absolute", False):
            actual = abs(actual)
        if isinstance(actual, str):
            actual = convert(actual)
        return compare(actual, expected)

    return matches


def load_rules(table: DeltaTable) -> tuple[list[tuple[int, str, Predicate]], int]:
    revisions = table.to_pyarrow_table(columns=["revision", "rules_json"]).to_pylist()
    if not revisions:
        return [], 0
    document = json.loads(max(revisions, key=lambda row: row["revision"])["rules_json"])
    if document["schema_version"] != 1:
        raise ValueError("Unsupported category rules schema version.")

    rules = []
    skipped = 0
    for rule in document["rules"]:
        if rule["enabled"]:
            try:
                predicate = compile_condition(rule["when"])
            except InferenceRequired:
                skipped += 1
                continue
            rules.append((rule["priority"], rule["then"]["category_id"].casefold(), predicate))
    return sorted(rules, key=lambda rule: rule[0], reverse=True), skipped


def matching_categories(row: dict, rules: list[tuple[int, str, Predicate]]) -> set[str]:
    for _, group in groupby(rules, key=lambda rule: rule[0]):
        matches = {category for _, category, predicate in group if predicate(row)}
        if matches:
            return matches
    return set()
