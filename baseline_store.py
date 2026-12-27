"""One scope transition per append. No historical projection calls on reads."""

import json
import os
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from uuid import UUID
from fcntl import flock, LOCK_EX

import pyarrow as pa
from deltalake import DeltaTable, Schema, write_deltalake
import approval as policy
from coordinated import require
from simulation_contract import verify, Snapshot
import plan_store as plans
from financial_ids import uuid7

TABLE = "financial_plan_baselines"
COLUMNS = (
    "owner id previous operation request execution digest stamp effective name plan content evidence".split()
)
SCHEMA = pa.schema(
    [pa.field(k, pa.string(), nullable=False) for k in COLUMNS]
    + [pa.field("sequence", pa.int64(), nullable=False), pa.field("payload", pa.string(), nullable=False)]
)
META = [*COLUMNS, "sequence"]


@contextmanager
def lock():
    with ExitStack() as stack:
        for name in (
            "patrimony",
            "bank_accounts",
            "journal_entries",
            "financial_goals",
            plans.sims.TABLE,
            plans.contexts.TABLE,
            plans.TABLE,
            TABLE,
        ):
            f = stack.enter_context((plans.sims.root() / f".{name}.lock").open("a"))
            flock(f, LOCK_EX)
        yield


def table(create=False):
    path = str(plans.sims.root() / TABLE)
    if create and not DeltaTable.is_deltatable(path):
        DeltaTable.create(path, schema=SCHEMA, mode="error")
    d = DeltaTable(path)
    require(d.schema() == Schema.from_arrow(SCHEMA), "Invalid baseline schema")
    return d


def migrate():
    with lock():
        table(True)


def rows(d, owner, columns=META, **filters):
    return d.to_pyarrow_table(
        columns=columns, filters=[("owner", "=", owner), *((k, "=", v) for k, v in filters.items())]
    ).to_pylist()


def head(d, owner):
    seq = max((r["sequence"] for r in rows(d, owner, ["sequence"])), default=0)
    if not seq:
        return dict(sequence=0, active=None)
    (r,) = rows(d, owner, sequence=seq)
    return dict(sequence=seq, active=None if r["operation"] == "terminate" else r["id"])


def metadata(d, r):
    end = rows(d, r["owner"], previous=r["id"])
    successor = end[0] if end else None
    status = (
        "active" if not successor else "terminated" if successor["operation"] == "terminate" else "superseded"
    )
    return dict(
        id=r["id"],
        name=r["name"],
        plan=r["plan"],
        stamp=r["stamp"],
        effective=r["effective"],
        status=status,
        previous=r["previous"],
        until=successor and successor["stamp"],
        successor=successor["id"] if status == "superseded" else None,
        termination=json.loads(successor["evidence"]) if status == "terminated" else None,
        content=r["content"],
        owner=r["owner"],
        execution=r["execution"],
        request=r["request"],
        evidence=json.loads(r["evidence"]),
    )


def load(d, owner, uid):
    (r,) = rows(d, owner, None, id=str(UUID(uid)))
    require(r["operation"] != "terminate", "Invalid baseline")
    c = json.loads(r["payload"])
    policy.integrity(c, r["content"])
    return r, c


def now():
    return datetime.now(timezone.utc)


def local_day(stamp):
    return stamp.astimezone(ZoneInfo(os.getenv("ERMES_TIMEZONE", "Europe/Madrid"))).date()


def differences(owner, plan):
    issues = []
    current = plans.contexts.latest(owner, id=plan["context_id"]).get(plan["context_id"])
    if not current or current["status"] != "active":
        issues.append("Context no disponible.")
    elif current["revision"] != plan["revision"] or json.loads(current["payload"]) != plan["context"]:
        latest = json.loads(current["payload"])
        issues.append(f"Context v{plan['revision']} → v{current['revision']}. Revisa límits i capacitat.")
        for k in ("limits", "capacity"):
            if latest[k] != plan["context"][k]:
                if k == "capacity":

                    def available(ctx):
                        cap = plans.contexts.Context.model_validate(ctx).capacity
                        return cap.totals()[1] if cap else "—"

                    issues.append(f"Capacitat {available(plan['context'])} → {available(latest)}")
                else:
                    issues.append("Límits o valoracions modificats. Obre el pla per revisar cada recurs.")
    if plans.contexts.currency() != plan["context"]["currency"]:
        issues.append("Divisa modificada.")
    live = (
        {r.key: r for r in plans.contexts.catalogue()}
        if any(l["resource"]["kind"] != "manual" for l in plan["context"]["limits"])
        else {}
    )
    for limit in plan["context"]["limits"]:
        r = limit["resource"]
        if r["kind"] == "manual":
            if r["quality"] != "manual_unverified" or r["account"] or not r["key"].startswith("manual/"):
                issues.append("Origen manual invàlid.")
        elif r["key"] not in live or live[r["key"]].model_dump() != r:
            issues.append(r["name"] + " · valoració o identitat modificada.")
    for t in plan["targets"]:
        try:
            plans.sims.validate_snapshot(Snapshot.model_validate(t["goal"]), plan["context"]["currency"])
        except ValueError:
            goal = t["goal"]
            matches = [
                x
                for x in plans.contexts.rows(plans.sims.root(), "financial_goals")
                if x["financial_goal_id"] == goal["financial_goal_id"]
            ]
            diff = (
                ", ".join(
                    f"{k} {goal[k]} → {matches[0].get(k)}"
                    for k in goal
                    if k != "updated_at" and str(goal[k]) != str(matches[0].get(k))
                )
                if matches
                else "No disponible"
            )
            issues.append(goal["name"] + " · " + (diff or "Revisió modificada."))
    return issues


def review(owner, token, today):
    uid, rev = token.split("@")
    item = max(plans.records(owner, id=str(UUID(uid))), key=lambda r: r["revision"])
    require(item["revision"] == int(rev) and item["status"] == "draft", "Pla caducat o arxivat.")
    data = policy.freeze(plans.public(item), today)
    data["blocks"].extend(differences(owner, data["plan"]))
    return data


def summary(data):
    result = data["result"]
    return {
        **{k: v for k, v in data.items() if k != "result"},
        "summary": result["summary"],
        "events": result["events"],
        "chart": [[r["day"], r["closing"]] for r in result["trajectory"]],
        "compatible": policy.compatible(data),
    }


def read(envelope):
    b = verify(envelope)
    owner, op = b["owner"], b["operation"]
    d = table()
    state = head(d, owner)
    if op == "baseline_list":
        offset = int(b.get("offset", 0))
        require(offset >= 0, "Invalid page")
        ids = sorted(
            (
                r["sequence"]
                for r in rows(d, owner, ["sequence", "operation"])
                if r["operation"] != "terminate"
            ),
            reverse=True,
        )
        page = ids[offset : offset + 10]
        return dict(
            **state,
            more=len(ids) > offset + 10,
            original=rows(d, owner, ["id"], sequence=ids[-1])[0]["id"] if ids else None,
            items=[metadata(d, rows(d, owner, sequence=i)[0]) for i in page],
        )
    if op == "baseline_review":
        data = review(owner, b["plan"], local_day(now()))
        result = dict(**state, data=summary(data), content=policy.digest(data))
        if state["active"]:
            old, prior = load(d, owner, state["active"])
            result.update(prior=summary(prior), previous=metadata(d, old))
        return result
    require(
        op in ("baseline_active", "baseline_open", "baseline_periods", "baseline_verify", "baseline_changes"),
        "Invalid read",
    )
    uid = state["active"] if op == "baseline_active" else b["id"]
    if not uid and op == "baseline_active":
        return state
    r, c = load(d, owner, uid)
    result = dict(**state, meta=metadata(d, r))
    if op == "baseline_active" and plans.table() is not None:
        revisions = plans.table().to_pyarrow_table(
            columns=["revision"], filters=[("owner", "=", owner), ("id", "=", c["result"]["id"])]
        )
        result["latest"] = max(revisions["revision"].to_pylist(), default=None)
    if op == "baseline_periods":
        start = int(b["offset"])
        periods = c["result"]["trajectory"]
        require(0 <= start < len(periods), "Invalid period")
        return dict(**result, periods=periods[start : start + 12], more=start + 12 < len(periods))
    if op == "baseline_verify":
        require(policy.compatible(c), "Engine unavailable")
        p = policy.Plan.model_validate(c["plan"])
        original = c["result"]
        projected = policy.project(p, original["id"], original["revision"])
        with policy.localcontext(policy.CONTEXT):
            policy.enrich(p, projected)
        result["matches"] = policy.digest(projected) == c["output"]
    if op == "baseline_changes":
        result["changes"] = differences(owner, c["plan"])
    return dict(**result, data=summary(c))


def write(envelope):
    b = verify(envelope)
    owner, op = b["owner"], b["operation"]
    key = str(UUID(b["request"]))
    request_digest = policy.digest({k: v for k, v in b.items() if k != "issued"})
    with lock():
        d = table()
        replay = rows(d, owner, request=key)
        if replay:
            (saved,) = replay
            require(saved["digest"] == request_digest, "Request reused")
            return dict(id=saved["id"], sequence=saved["sequence"])
        state = head(d, owner)
        require(state["sequence"] == b["sequence"] and b["execution"], "Stale lifecycle")
        policy.transition(op, state["active"], b["active"], b["confirmed"])
        stamp = now()
        today = local_day(stamp)
        uid = uuid7(stamp)
        if state["active"]:
            old, _ = load(d, owner, state["active"])
        if op == "terminate":
            reason = b.get("reason", "")
            require(
                b["content"] == old["content"] and isinstance(reason, str) and len(reason) <= 64,
                "Invalid termination",
            )
            evidence = dict(
                reason=reason,
                execution=b["execution"],
                request=key,
                owner=owner,
                stamp=stamp.isoformat(),
                effective=str(today),
            )
            payload = ""
            name = old["name"]
        else:
            c = review(owner, b["plan"], today)
            policy.consent(c, b)
            payload = policy.encode(c)
            name = c["name"]
            evidence = dict(
                policy=policy.VERSION,
                calculation=c["result"]["summary"]["fingerprint"],
                output=c["output"],
                warnings=b["warnings"],
                consent=c["statement"],
            )
        row = dict(
            owner=owner,
            id=uid,
            previous=b["active"] or "",
            operation=op,
            request=key,
            execution=b["execution"],
            digest=request_digest,
            stamp=stamp.isoformat(),
            effective=str(today),
            name=name,
            plan=b.get("plan", ""),
            content=b["content"],
            evidence=policy.encode(evidence),
            sequence=state["sequence"] + 1,
            payload=payload,
        )
        write_deltalake(d, pa.Table.from_pylist([row], schema=SCHEMA), mode="append")
        return dict(id=uid, sequence=row["sequence"])


if __name__ == "__main__":
    migrate()
