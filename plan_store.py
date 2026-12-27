"""One private append-only Delta row per coordinated plan revision."""

import json
from contextlib import contextmanager, ExitStack
from datetime import datetime, timezone
from fcntl import flock, LOCK_EX
from uuid import UUID
from hashlib import sha256

import pyarrow as pa
from deltalake import DeltaTable, Schema, write_deltalake
from financial_ids import uuid7
from coordinated import Plan, project
from simulation_contract import verify
import simulation_store as sims
import planning_store as contexts

TABLE = "financial_plans"
SCHEMA = pa.schema([*contexts.SCHEMA, pa.field("description", pa.string(), nullable=False)])


@contextmanager
def lock():
    with ExitStack() as stack:
        for name in ("financial_goals", sims.TABLE, contexts.TABLE, TABLE):
            f = stack.enter_context((sims.root() / f".{name}.lock").open("a"))
            flock(f, LOCK_EX)
        yield


def table():
    path = str(sims.root() / TABLE)
    if not DeltaTable.is_deltatable(path):
        return None
    d = DeltaTable(path)
    if d.schema() != Schema.from_arrow(SCHEMA):
        raise ValueError("Incompatible plan schema")
    return d


def migrate():
    with lock():
        if table() is None:
            DeltaTable.create(str(sims.root() / TABLE), schema=SCHEMA, mode="error")
        table()


def records(owner, **filters):
    delta = table()
    if delta is None:
        return []
    conditions = [("owner", "=", owner), *((k, "=", v) for k, v in filters.items())]
    return delta.to_pyarrow_table(filters=conditions).to_pylist()


def public(row, full=True):
    item = {k: row[k] for k in ("id", "name", "description", "revision", "status")}
    payload = json.loads(row["payload"])
    item.update(
        calculated_at=payload.get("calculated_at", row["updated_at"].isoformat()),
        summary=payload["summary"],
        currency=payload["plan"]["context"]["currency"],
    )
    if full:
        item["plan"] = payload["plan"]
    return item


def read(envelope):
    b = verify(envelope)
    owner = b["owner"]
    op = b["operation"]
    if op == "plan_list":
        latest = {}
        for r in records(owner):
            if r["revision"] > latest.get(r["id"], {}).get("revision", 0):
                latest[r["id"]] = r
        rows = list(latest.values())
    elif op in ("plan_history", "plan_open"):
        rows = records(owner, id=str(UUID(b["id"])))
        if op == "plan_open":
            if not b.get("historical") and max(r["revision"] for r in rows) != b["revision"]:
                raise ValueError("Stale revision")
            (item,) = [r for r in rows if r["revision"] == b["revision"]]
            return public(item)
    else:
        raise ValueError("Invalid request")
    if len(rows) > 100:
        raise ValueError("Too many plans")
    return dict(items=[public(r, False) for r in sorted(rows, key=lambda x: x["updated_at"], reverse=True)])


def checked_payload(owner, b):
    plan = Plan.model_validate(b["plan"])
    context = contexts.latest(owner, id=plan.context_id)[plan.context_id]
    if (
        context["revision"] != plan.revision
        or context["status"] != "active"
        or json.loads(context["payload"]) != plan.context.model_dump()
    ):
        raise ValueError("Refresh context")
    for t in plan.targets:
        sims.validate_snapshot(t.goal, plan.context.currency)
        if t.template:
            uid, rev = t.template.split("@")
            d = sims.table()
            (item,) = d.to_pyarrow_table(
                filters=[("id", "=", uid), ("owner", "=", owner), ("revision", "=", int(rev))]
            ).to_pylist()
            if item["goal_id"] != t.goal.financial_goal_id or item["status"] != "active":
                raise ValueError("Invalid template")
    summary = project(plan)["summary"]
    if json.loads(json.dumps(summary, default=str)) != b["summary"]:
        raise ValueError("Recalculate")
    return json.dumps(
        dict(plan=plan.model_dump(), summary=summary, calculated_at=datetime.now(timezone.utc).isoformat()),
        default=str,
    )


def write(envelope):
    b = verify(envelope)
    op = b["operation"]
    if (
        op not in ("plan_create", "plan_update", "plan_copy", "plan_archive", "plan_restore")
        or b.get("confirmed") is not True
    ):
        raise ValueError("Invalid operation")
    key = str(UUID(b["request"]))
    owner = b["owner"]
    digest = sha256(
        json.dumps({k: v for k, v in b.items() if k != "issued"}, sort_keys=True).encode()
    ).hexdigest()
    with lock():
        replay = records(owner, request=key)
        if replay:
            (saved,) = replay
            if saved["digest"] != digest:
                raise ValueError("Already used")
            return public(saved)
        old = None
        if op != "plan_create":
            old = max(records(owner, id=str(UUID(b["id"]))), key=lambda r: r["revision"])
            if old["revision"] != b["revision"] or (old["status"] == "archived") != (op == "plan_restore"):
                raise ValueError("Stale plan")
        if op in ("plan_archive", "plan_restore"):
            name, description, payload = old["name"], old["description"], old["payload"]
        else:
            name = b["name"].strip()
            description = b["description"]
            if not 1 <= len(name) <= 64 or len(description) > 64:
                raise ValueError("Invalid plan name")
            payload = checked_payload(owner, b)
        new = op in ("plan_create", "plan_copy")
        now = datetime.now(timezone.utc)
        row = dict(
            id=uuid7(now) if new else old["id"],
            owner=owner,
            request=key,
            digest=digest,
            revision=1 if new else old["revision"] + 1,
            parent=f"{old['id']}@{old['revision']}" if old else None,
            created_at=now if new else old["created_at"],
            updated_at=now,
            name=name,
            description=description,
            status="archived" if op == "plan_archive" else "draft",
            execution=b["execution"],
            operation=op,
            payload=payload,
        )
        delta = table()
        if delta is None:
            raise ValueError("Run plan migration")
        write_deltalake(delta, pa.Table.from_pylist([row], schema=SCHEMA), mode="append")
        return public(row)


if __name__ == "__main__":
    migrate()
