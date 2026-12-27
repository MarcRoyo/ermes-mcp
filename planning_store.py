"""Private MCP storage for confirmed planning assumptions."""

import json
import os
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from fcntl import flock, LOCK_EX
from uuid import UUID
from zoneinfo import ZoneInfo

import pyarrow as pa
from deltalake import DeltaTable, Schema, write_deltalake

import simulation_store as db
from financial_goals import rows
from financial_ids import uuid7
from planning import Context, resolve
from projection_references import observe, valuation
from simulation_contract import verify
from monthly import currency

TABLE = "financial_planning_contexts"
SCHEMA = pa.schema(
    [f for f in db.SCHEMA if f.name != "goal_id"] + [pa.field("digest", pa.string(), nullable=False)]
)


@contextmanager
def lock():
    with ExitStack() as stack:
        for name in ("patrimony", "bank_accounts", "journal_entries", TABLE):
            stream = stack.enter_context((db.root() / f".{name}.lock").open("a"))
            flock(stream, LOCK_EX)
        yield


def table():
    path = str(db.root() / TABLE)
    if not DeltaTable.is_deltatable(path):
        return None
    delta = DeltaTable(path)
    if delta.schema() != Schema.from_arrow(SCHEMA):
        raise ValueError("Incompatible planning schema")
    return delta


def migrate():
    with lock():
        if table() is None:
            DeltaTable.create(str(db.root() / TABLE), schema=SCHEMA, mode="error")
        table()


def catalogue():
    root = db.root()
    today = datetime.now(ZoneInfo(os.getenv("ERMES_TIMEZONE", "Europe/Madrid"))).date()
    tables = {
        name: rows(root, name)
        for name in (
            "assets",
            "bank_accounts",
            "investment_accounts",
            "brokerage_investment_accounts",
            "managed_investment_accounts",
            "data_imports",
        )
    }

    def observation(key, code):
        return valuation(
            root, dict(scope_type="asset", scope_id=key, goal_type="project"), code, today, catalogue=tables
        )

    return resolve(tables, observation)


def latest(owner, **filters):
    delta = table()
    if delta is None:
        return {}
    conditions = [("owner", "=", owner), *((k, "=", v) for k, v in filters.items())]
    current = {}
    for batch in delta.to_pyarrow_table(filters=conditions).to_batches():
        for r in batch.to_pylist():
            if r["revision"] > current.get(r["id"], {}).get("revision", 0):
                current[r["id"]] = r
    return current


def public(row, full=True):
    item = {k: row[k] for k in ("id", "name", "revision", "status")}
    if full:
        item["context"] = json.loads(row["payload"])
    return item


def read(envelope):
    b = verify(envelope)
    op = b["operation"]
    if op == "resources":
        with lock():
            return dict(currency=currency(), items=[r.model_dump() for r in catalogue()])
    if op in ("capacity_budget", "capacity_history"):
        return observe(
            db.root(),
            dict(currency=currency(), operation=op.removeprefix("capacity_"), period=b["period"]),
            signed_surplus=True,
        )
    if op == "contexts":
        records = latest(b["owner"])
        if len(records) > 200:
            raise ValueError("Too many contexts")
        return dict(items=[public(r, False) for r in records.values()])
    if op == "context":
        r = latest(b["owner"], id=str(UUID(b["id"])))[b["id"]]
        if r["revision"] != b["revision"]:
            raise ValueError("Stale context")
        return public(r)
    raise ValueError("Invalid request")


def write(envelope):
    from hashlib import sha256

    b = verify(envelope)
    owner, op, key = b["owner"], b["operation"], str(UUID(b["request"]))
    if (
        op not in ("context_create", "context_update", "context_archive", "context_restore")
        or b.get("confirmed") is not True
    ):
        raise ValueError("Unconfirmed operation")
    digest = sha256(
        json.dumps({k: v for k, v in b.items() if k != "issued"}, sort_keys=True).encode()
    ).hexdigest()
    with lock():
        replay = latest(owner, request=key)
        if replay:
            (saved,) = replay.values()
            if saved["digest"] != digest:
                raise ValueError("Request already used")
            return public(saved)
        now = datetime.now(timezone.utc)
        old = None
        if op != "context_create":
            old = latest(owner, id=str(UUID(b["id"])))[b["id"]]
            if old["revision"] != b["revision"] or (old["status"] == "archived") != (op == "context_restore"):
                raise ValueError("Stale revision or transition")
        if op in ("context_archive", "context_restore"):
            name, payload = old["name"], old["payload"]
        else:
            name = b["name"].strip()
            ctx = Context.model_validate(b["context"])
            if not 1 <= len(name) <= 64 or ctx.currency != currency() or not (ctx.limits or ctx.capacity):
                raise ValueError("Invalid context")
            live = {r.key: r for r in catalogue()} if ctx.limits else {}
            for l in ctx.limits:
                r = l.resource
                if r.kind == "manual":
                    if not r.key.startswith("manual/") or r.quality != "manual_unverified" or r.account:
                        raise ValueError("Invalid declaration")
                elif r != live.get(r.key):
                    raise ValueError("Refresh changed resource")
                if l.issue(
                    ctx.currency,
                    now.astimezone(ZoneInfo(os.getenv("ERMES_TIMEZONE", "Europe/Madrid"))).date(),
                ) not in (None, "manual_unverified"):
                    raise ValueError("Invalid limit")
            payload = ctx.model_dump_json()
        row = dict(
            id=old["id"] if old else uuid7(now),
            revision=old["revision"] + 1 if old else 1,
            parent=f"{old['id']}@{old['revision']}" if old else None,
            created_at=old["created_at"] if old else now,
            status="archived" if op == "context_archive" else "active",
            updated_at=now,
            name=name,
            payload=payload,
            owner=owner,
            request=key,
            execution=b["execution"],
            operation=op,
            digest=digest,
        )
        delta = table()
        if delta is None:
            raise ValueError("Migrate planning schema first")
        write_deltalake(delta, pa.Table.from_pylist([row], schema=SCHEMA), mode="append")
        return public(row)


if __name__ == "__main__":
    migrate()
