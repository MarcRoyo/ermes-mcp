"""Single-account, append-only simulation revisions. No generic SQL exposure."""

import json
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from fcntl import LOCK_EX, flock
from pathlib import Path
from uuid import UUID

import pyarrow as pa
from deltalake import DeltaTable, Schema, write_deltalake

from financial_ids import uuid7
from simulation_contract import Configuration, verify

TABLE = "financial_projection_configurations"
SCHEMA = pa.schema(
    [
        pa.field(name, pa.string(), nullable=False)
        for name in (
            "id",
            "goal_id",
            "owner",
            "name",
            "status",
            "operation",
            "execution",
            "request",
            "payload",
        )
    ]
    + [
        pa.field("revision", pa.int64(), nullable=False),
        ("parent", pa.string()),
        ("created_at", pa.timestamp("us", tz="UTC")),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)


def root():
    return Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])


@contextmanager
def locked():
    with (
        (root() / ".financial_goals.lock").open("a") as goals,
        (root() / f".{TABLE}.lock").open("a") as configs,
    ):
        flock(goals, LOCK_EX)
        flock(configs, LOCK_EX)
        yield


def table():
    path = str(root() / TABLE)
    if not DeltaTable.is_deltatable(path):
        return None
    delta = DeltaTable(path)
    if delta.schema() != DeltaTableSchema:
        raise ValueError("Incompatible simulation schema")
    return delta


DeltaTableSchema = Schema.from_arrow(SCHEMA)


def migrate():
    with locked():
        if table() is None:
            DeltaTable.create(str(root() / TABLE), schema=SCHEMA, mode="error")
        table()


def latest(owner, identifier=None, goal=None, request=None):
    delta = table()
    if delta is None:
        return {}
    filters = [("owner", "=", owner)]
    for key, value in (("id", identifier), ("goal_id", goal), ("request", request)):
        if value:
            filters.append((key, "=", value))
    records = {}
    for batch in delta.to_pyarrow_table(filters=filters).to_batches():
        for row in batch.to_pylist():
            if row["revision"] > records.get(row["id"], {}).get("revision", 0):
                records[row["id"]] = row
    return records


def public(row):
    return dict(
        id=row["id"],
        name=row["name"],
        status=row["status"],
        revision=row["revision"],
        updated_at=row["updated_at"].isoformat(),
        config=json.loads(row["payload"]),
    )


def read(envelope):
    b = verify(envelope)
    if b["operation"] != "list" or b.get("status") not in (None, "active", "archived"):
        raise ValueError("Invalid query")
    records = latest(b["owner"], b.get("id"), b.get("goal"))
    matches = [public(r) for r in records.values() if not b.get("status") or b["status"] == r["status"]]
    if len(matches) > 200:
        raise ValueError("Filter simulations by goal")
    return {"items": sorted(matches, key=lambda x: x["updated_at"], reverse=True)}


def validate_goal(config):
    validate_snapshot(config.goal, config.inputs.currency)


def validate_snapshot(goal, currency):
    delta = DeltaTable(str(root() / "financial_goals"))
    rows = delta.to_pyarrow_table(filters=[("financial_goal_id", "=", goal.financial_goal_id)]).to_pylist()
    if len(rows) != 1 or goal.status != "active":
        raise ValueError("Missing or inactive goal")
    current = rows[0]
    for key, value in goal.model_dump().items():
        actual = current.get(key)
        if key == "updated_at":
            if datetime.fromisoformat(value) != actual:
                raise ValueError("Stale goal")
        elif value != (str(actual) if actual is not None else None):
            raise ValueError("Goal has changed")
    if goal.target_currency and goal.target_currency != currency:
        raise ValueError("Currency changed")


def write(envelope):
    b = verify(envelope)
    owner, op, request = b["owner"], b["operation"], str(UUID(b["request"]))
    if op not in ("create", "update", "duplicate", "archive", "restore"):
        raise ValueError("Unsupported operation")
    with locked():
        replay = latest(owner, request=request)
        if replay:
            (saved,) = replay.values()
            if saved["operation"] != op or saved["execution"] != b["execution"]:
                raise ValueError("Action already processed")
            return public(saved)
        now = datetime.now(timezone.utc)
        old = None
        if op != "create":
            old = latest(owner, str(UUID(b["id"]))).get(b["id"])
            if not old or old["revision"] != b["revision"] or old["goal_id"] != b["goal"]:
                raise ValueError("Stale simulation")
            if (op == "restore") != (old["status"] == "archived"):
                raise ValueError("Invalid transition")
        new = op in ("create", "duplicate")
        if op in ("archive", "restore"):
            payload, name = old["payload"], old["name"]
        else:
            name = b["name"].strip()
            if not 1 <= len(name) <= 64:
                raise ValueError("Invalid name")
            config = Configuration.model_validate(b["config"])
            if config.goal.financial_goal_id != b["goal"]:
                raise ValueError("Invalid goal")
            config.reproduce()
            validate_goal(config)
            payload = config.model_dump_json()
        row = dict(
            id=uuid7(now) if new else old["id"],
            goal_id=b["goal"],
            name=name,
            payload=payload,
            owner=owner,
            operation=op,
            execution=b["execution"],
            request=request,
            parent=f"{old['id']}@{old['revision']}" if old else None,
            revision=1 if new else old["revision"] + 1,
            status="archived" if op == "archive" else "active",
            created_at=now if new else old["created_at"],
            updated_at=now,
        )
        delta = table()
        if delta is None:
            raise ValueError("Run simulation schema migration first")
        write_deltalake(delta, pa.Table.from_pylist([row], schema=SCHEMA), mode="append")
        return public(row)


if __name__ == "__main__":
    migrate()


def reference(envelope):
    from projection_references import observe
    from simulation_contract import Snapshot

    b = verify(envelope)
    goal = Snapshot.model_validate(b["goal"])
    validate_snapshot(goal, b["currency"])
    return observe(root(), b)
