"""Private observation sets. Each explicit edit appends a frozen report revision."""

from datetime import date
import json
import os
from uuid import UUID
from fcntl import flock, LOCK_EX
from contextlib import contextmanager
import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable, Schema, write_deltalake
from financial_ids import uuid7
from simulation_contract import verify
from monthly import reporting_policy
import baseline_store as base
from approval import digest, encode
from coordinated import require
import observations as obs

TABLE = "financial_observations"
root = base.plans.sims.root
META = "id owner baseline day stamp operation request execution digest integrity".split()
SCHEMA = pa.schema(
    [pa.field(k, pa.string(), nullable=False) for k in META + ["payload"]]
    + [pa.field("revision", pa.int64(), nullable=False)]
)


@contextmanager
def lock():
    with base.lock(), (root() / f".{TABLE}.lock").open("a") as stream:
        flock(stream, LOCK_EX)
        yield


def table(create=False):
    path = str(root() / TABLE)
    if create and not DeltaTable.is_deltatable(path):
        DeltaTable.create(path, schema=SCHEMA, mode="error")
    d = DeltaTable(path)
    require(d.schema() == Schema.from_arrow(SCHEMA), "Invalid observations schema")
    return d


def migrate():
    with lock():
        table(True)


def load_rows(owner, columns=None, **filters):
    return (
        table()
        .to_pyarrow_table(
            columns=columns, filters=[("owner", "=", owner), *((k, "=", v) for k, v in filters.items())]
        )
        .to_pylist()
    )


def select_baseline(owner, day, mode):
    d = base.table()
    zone = os.getenv("ERMES_TIMEZONE", "Europe/Madrid")
    entries = base.rows(d, owner, ["id", "sequence", "operation", "effective", "stamp"])
    entries.sort(key=lambda r: r["sequence"])
    require(entries and mode in ("original", "current", "effective"), "No hi ha base aprovada.")
    if mode == "effective":
        entries = [r for r in entries if r["effective"] <= day]
    require(entries, "No hi ha base en aquesta data.")
    chosen = entries[0 if mode == "original" else -1]
    require(chosen["operation"] != "terminate" and chosen["effective"] <= day, "Base no vigent.")
    row, c = base.load(d, owner, chosen["id"])
    meta = base.metadata(d, row)
    require(mode != "effective" or obs.effective(meta, day, zone), "Base no vigent.")
    require(any(r["day"] == day for r in c["result"]["trajectory"]), "Data fora de l’horitzó.")
    return meta, c


def sources(p, day):
    tables = {}
    versions = {}
    for name in (
        "assets",
        "bank_accounts",
        "investment_accounts",
        "brokerage_investment_accounts",
        "managed_investment_accounts",
        "categories",
        "data_imports",
    ):
        path = str(root() / name)
        tables[name] = []
        if DeltaTable.is_deltatable(path):
            d = DeltaTable(path)
            versions[name] = d.version()
            tables[name] = d.to_pyarrow_table().to_pylist()
    roles = reporting_policy({r["id"]: r for r in tables["categories"]})
    keys = {x["resource"] for x in p["pools"]}
    ibans = [r["iban"] for r in tables["bank_accounts"] if r["asset_id"] in keys]
    path = str(root() / "journal_entries")
    journal = []
    if ibans and DeltaTable.is_deltatable(path):
        d = DeltaTable(path)
        versions["journal_entries"] = d.version()
        fields = "record_id record_fingerprint operation_date value_date amount balance account_number currency imported_at import_id category_id".split()
        dataset = d.to_pyarrow_dataset()
        require(set(fields) <= set(dataset.schema.names), "Falten camps del diari.")
        op = ds.field("operation_date")
        query = (
            (op >= date.fromisoformat(p["start"]))
            & (op <= date.fromisoformat(day))
            & ds.field("account_number").isin(ibans)
        )
        journal = dataset.head(10001, columns=fields, filter=query).to_pylist()
        require(len(journal) <= 10000, "Més de 10000 moviments. Revisió no disponible.")
    return obs.measurements(p, day, tables, journal, versions, roles)


def restore(row):
    payload = json.loads(row["payload"])
    require(digest(payload) == row["integrity"], "Revisió inconsistent.")
    return payload


def current(b):
    day = b["day"]
    obs.close(day, base.local_day(base.now()))
    owner = b["owner"]
    meta, c = select_baseline(owner, day, b["mode"])
    matches = dict(baseline=meta["id"], day=day)
    rev = max((r["revision"] for r in load_rows(owner, ["revision"], **matches)), default=0)
    evidence = sources(c["plan"], day)
    choices = obs.rules()
    reset = False
    if rev:
        (row,) = load_rows(owner, revision=rev, **matches)
        old = restore(row)
        if old["evidence"] == evidence:
            choices = old["choices"]
        else:
            reset = True
    token = digest([owner, meta["id"], meta["content"], meta["status"], day, b["mode"], rev, evidence])
    return dict(
        **matches,
        owner=owner,
        mode=b["mode"],
        revision=rev,
        token=token,
        content=meta["content"],
        status=meta["status"],
        name=meta["name"],
        evidence=evidence,
        choices=choices,
        reset=reset,
    ), c


def calculate(data, c):
    from monitoring import analyze

    data["report"] = analyze(c, data["evidence"], data["choices"])
    data["pools"] = {p["key"]: p["resource"] for p in c["plan"]["pools"]}
    data["events"] = [
        f["key"] for f in c["plan"]["flows"] if f["kind"] in ("payment", "addition", "withdrawal")
    ]
    data["generated"] = base.now().isoformat()
    data["start"] = c["plan"]["start"]
    data["calculated"] = c["calculated"]


def page(data, offset=0):
    require(type(offset) == int and 0 <= offset <= 10000, "Invalid offset")
    result = {k: v for k, v in data.items() if k not in ("evidence", "choices", "owner")}
    report = data["report"]
    state = report["state"]
    flows = state["flows"]
    subset = {k: flows[k] for k in sorted(flows, key=lambda k: (flows[k]["day"], k))[offset : offset + 20]}
    resources={k:{field:v for field,v in item.items() if field!="marks"} for k,item in state["resources"].items()}
    result.update(
        report={**report, "state": {**state, "resources":resources,"flows": subset}},
        offset=offset,
        count=len(flows),
        unresolved=sum(bool(f["remaining"]) for f in flows.values()),
        import_cutoff=max((x["import_cutoff"] for x in resources.values() if x.get("import_cutoff")), default=None),
    )
    return json.loads(encode(result))


def read(envelope):
    b = verify(envelope)
    op = b["operation"]
    if op == "monitor_history":
        offset = b.get("offset", 0)
        require(type(offset) == int and offset >= 0, "Invalid page")
        rows = load_rows(b["owner"], ["id", "day", "stamp", "baseline", "revision", "operation"])
        rows.sort(key=lambda x: x["stamp"], reverse=True)
        return dict(items=rows[offset : offset + 25], more=len(rows) > offset + 25)
    if op == "monitor_open":
        (row,) = load_rows(b["owner"], id=str(UUID(b["id"])))
        data = restore(row)
        data["historical"] = True
    else:
        require(op == "monitor", "Invalid request")
        data, c = current(b)
        if b.get("token"):
            require(data["token"] == b["token"], "Refresh required")
        calculate(data, c)
    return page(data, b.get("offset", 0))


def change(data, op, v):
    choices = data["choices"]
    flows = data["evidence"]["flows"]
    if op in ("manual", "portion"):
        key = v["resource"]
        require(key in data["evidence"]["observations"], "Recurs desconegut.")
        obs.amount(v["amount"])
        choices[op][key] = v["amount"]
        if op == "manual":
            choices["portion"].pop(key, None)
        for pool, resource in data["pools"].items():
            if resource == key:
                choices["pools"].pop(pool, None)
    elif op == "allocate":
        choices["pools"][v["pool"]] = v["amount"]
    elif op == "pair":
        require(v["id"] in flows and v["other"] in flows and v["id"] not in choices["pairs"], "Invalid pair")
        choices["pairs"][v["id"]] = v["other"]
    elif op == "classify":
        require(v["id"] in flows, "Invalid movement")
        choices["assign"].setdefault(v["id"], []).append(
            dict(kind=v["kind"], amount=v["amount"], event=v["event"])
        )
    elif op == "clear":
        choices["assign"].pop(v["id"], None)
        choices["pairs"] = {k: a for k, a in choices["pairs"].items() if v["id"] not in (k, a)}
    elif op == "coverage":
        require(v["accept"] == "yes", "Confirmation required")
    else:
        require(op == "save_report", "Invalid command")
    if op not in ("save_report","allocate"):
        choices["complete"] = op == "coverage"


def write(envelope):
    b = verify(envelope)
    require(b["confirmed"] is True and b["execution"], "Confirmation required")
    owner = b["owner"]
    request = str(UUID(b["request"]))
    signature = digest({k: v for k, v in b.items() if k != "issued"})
    with lock():
        replay = load_rows(owner, request=request)
        if replay:
            (row,) = replay
            require(signature == row["digest"], "Request reused")
            data = restore(row)
            data["historical"] = True
            return page(data)
        data, c = current(b)
        require(b["token"] == data["token"] and b["revision"] == data["revision"], "Stale evidence")
        data["pools"] = {p["key"]: p["resource"] for p in c["plan"]["pools"]}
        change(data, b["operation"], b["values"])
        stamp = base.now()
        uid = uuid7(stamp)
        rev = data["revision"] + 1
        data.update(
            revision=rev,
            id=uid,
            token=digest(
                [
                    owner,
                    data["baseline"],
                    data["content"],
                    data["status"],
                    data["day"],
                    data["mode"],
                    rev,
                    data["evidence"],
                ]
            ),
        )
        calculate(data, c)
        payload = encode(data)
        require(len(payload.encode()) <= 16777216, "Report too large")
        row = dict(
            id=uid,
            owner=owner,
            baseline=data["baseline"],
            day=data["day"],
            stamp=stamp.isoformat(),
            operation=b["operation"],
            execution=b["execution"],
            request=request,
            digest=signature,
            integrity=digest(data),
            revision=rev,
            payload=payload,
        )
        write_deltalake(table(), pa.Table.from_pylist([row], schema=SCHEMA), mode="append")
        return page(data)


if __name__ == "__main__":
    migrate()
