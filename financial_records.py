import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from fcntl import LOCK_EX, flock
from pathlib import Path
from uuid import UUID

import pyarrow as pa

from deltalake import DeltaTable, write_deltalake
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from bank_accounts import ACCOUNT_SCHEMA, normalize_iban
from bank_accounts_admin import BANK_ASSET_FIELDS, bank_asset
from patrimony_admin import (
    FORMAT_CHECKER, SCHEMAS, TABLE_FIELDS, sync_institution, convert, finish_operation, open_table, plan_import, read_rows,
    validate_investment_accounts, write_operation,
)


def validate_config(config: Path, slug: str, document: dict) -> None:
    schema = json.loads((config / slug / f"{slug}.schema.json").read_text(encoding="utf-8"))
    try:
        Draft202012Validator(schema, format_checker=FORMAT_CHECKER).validate(document)
    except ValidationError as exc:
        field = ".".join(str(part) for part in exc.absolute_path)
        if exc.validator == "required":
            missing = ", ".join(key for key in exc.validator_value if key not in exc.instance)
            field = f"{field}.{missing}" if field else missing
        raise ValueError(f"{slug.replace('-', '_')}: revisa {field or 'el registre'} ({exc.validator}).") from exc


def prepare_records(kind: str, fields: dict, config: Path) -> tuple[dict, dict | None]:
    fields = json.loads(json.dumps(fields, allow_nan=False), parse_float=Decimal)
    bank = None
    if kind == "liability":
        document = {"liabilities": [fields]}
    elif kind == "asset":
        if fields.get("asset_type") in {"investment_account", "bank_account"}:
            raise ValueError("Per a aquest actiu, indica el tipus de compte.")
        document = {"assets": [fields]}
    elif kind == "bank":
        bank = dict(fields)
        asset_id = bank.pop("asset_id", None)
        asset_fields = {key: bank.pop(key) for key in BANK_ASSET_FIELDS if key in bank}
        validate_config(config, "bank-accounts", {"schema_version": 1, "accounts": [bank]})
        bank["record_id"] = str(UUID(bank["record_id"]))
        bank = {key: value.strip() if isinstance(value, str) else value for key, value in bank.items()}
        bank["iban"] = normalize_iban(bank["iban"])
        bank.setdefault("is_active", True)
        for key in ("bic", "currency"):
            if key in bank:
                bank[key] = bank[key].upper()
        asset = bank_asset(bank, asset_fields, asset_id)
        bank["asset_id"] = asset_id
        document = {"assets": [asset]}
    elif kind in {"managed", "brokerage"}:
        asset = {key: fields.pop(key) for key in ("asset_id", "alias", "description", "status", "currency", "institution_id", "external_code") if key in fields}
        asset["asset_type"] = "investment_account"
        asset.setdefault("status", "active")
        code = fields.get("account_code") or fields.get("brokerage_account_code")
        if code:
            asset.setdefault("external_code", code)
        account = {key: fields.pop(key) for key in ("account_code", "cash_account_asset_id") if key in fields}
        account.update(ref="investment", asset_id=asset.get("asset_id"), investment_account_type=kind)
        document = {
            "assets": [asset],
            "investment_accounts": [account],
            f"{kind}_investment_accounts": [{**fields, "investment_account_id": "@investment"}],
        }
    else:
        raise ValueError("Tipus de registre desconegut.")

    for name, rows in document.items():
        validate_config(config, name.replace("_", "-"), {"schema_version": 1, name: rows})
    return document, bank


def plan_financial_record(root: Path, document: dict, bank: dict | None) -> dict:
    existing = read_rows(root)
    if bank is not None:
        table = open_table(root, "bank_accounts")
        if table is not None:
            for row in table.to_pyarrow_table().to_pylist():
                if (
                    normalize_iban(row["iban"]) == bank["iban"]
                    or row["record_id"] == bank["record_id"]
                    or row.get("asset_id") == bank["asset_id"]
                ) and any(row.get(key) != value for key, value in bank.items()):
                    raise ValueError("Ja hi ha un compte bancari amb aquest IBAN, identificador o actiu i dades diferents.")
        for asset in existing["assets"].values():
            if asset["asset_type"] == "bank_account" and asset["external_code"] == bank["iban"]:
                if any(asset[key] != value for key, value in document["assets"][0].items()):
                    raise ValueError("Ja hi ha un actiu bancari amb aquest IBAN i dades diferents.")
    return plan_import(document, existing)


def validate_financial_record(kind: str, fields: dict) -> dict:
    if kind == "institution":
        return write_institution(fields, save=False)
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    document, bank = prepare_records(kind, fields, config)
    plan_financial_record(root, document, bank)
    return {"valid": True}


def save_financial_record(kind: str, fields: dict) -> dict:
    if kind == "institution":
        return write_institution(fields, save=True)
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    document, bank = prepare_records(kind, fields, config)
    root.mkdir(parents=True, exist_ok=True)
    pending = root / ".patrimony-pending.json"
    with (root / ".patrimony.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if pending.exists():
            finish_operation(root, pending)
        rows = plan_financial_record(root, document, bank)
        write_operation(root, pending, {"action": "import", "rows": rows, "bank_account": bank})
    return {"saved": True}


def investment_tables(brokerage: bool) -> tuple[str, str, str]:
    subtype = "brokerage" if brokerage else "managed"
    return "assets", "investment_accounts", f"{subtype}_investment_accounts"


FIXED_FIELDS = {"institution_short_name", "asset_id", "investment_account_id", "asset_type", "investment_account_type"}


def managed_records(existing: dict, brokerage: bool = False):
    assets, accounts, managed = (existing[name] for name in investment_tables(brokerage))
    for subtype in managed.values():
        account = accounts[subtype["investment_account_id"]]
        yield assets[account["asset_id"]], account, subtype


def managed_snapshot(record: tuple) -> dict:
    asset, account, subtype = record
    fields = {
        field: row[field]
        for name, row in zip(investment_tables(account["investment_account_type"] == "brokerage"), record, strict=True)
        for field, _ in TABLE_FIELDS[name][1]
    }
    version = sha256(json.dumps(record, sort_keys=True, default=str).encode()).hexdigest()
    return json.loads(json.dumps({"asset_id": asset["asset_id"], "version": version, "fields": fields}, default=str))


def find_managed_records(targets: list[str], brokerage: bool = False) -> dict:
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    with (root / ".patrimony.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if (root / ".patrimony-pending.json").exists():
            raise ValueError("Hi ha una operació de patrimoni pendent.")
        records = list(managed_records(read_rows(root), brokerage))
        selected = {}
        for target in targets:
            identifier = target.strip().casefold()
            matches = [
                record for record in records
                if identifier in {
                    str(value).casefold() for value in (
                        record[0]["asset_id"], record[0]["alias"], record[0]["description"],
                        record[1]["account_code"],
                    ) if value is not None
                }
            ]
            if len(matches) != 1:
                return {"target": target, "candidates": [
                    {key: asset[key] for key in ("asset_id", "alias", "description")}
                    for asset, _, _ in matches[:10]
                ]}
            snapshot = managed_snapshot(matches[0])
            selected[snapshot["asset_id"]] = snapshot
    return {"records": list(selected.values())}


def edit_managed_records(versions: dict[str, str], changes: dict, *, save: bool = False, brokerage: bool = False) -> dict:
    if not versions or not changes:
        raise ValueError("Indica almenys una cartera i un camp per modificar.")
    tables = investment_tables(brokerage)
    editable = {
        field for name in tables for field, _ in TABLE_FIELDS[name][1]
    } - FIXED_FIELDS
    if brokerage:
        editable = {"institution_id"}
    if unknown := changes.keys() - editable:
        raise ValueError(f"Camps que no es poden modificar: {', '.join(sorted(unknown))}.")
    numeric_changes = json.loads(json.dumps(changes, allow_nan=False), parse_float=Decimal)
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    pending = root / ".patrimony-pending.json"
    with (root / ".patrimony.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if pending.exists():
            if not save:
                raise ValueError("Hi ha una operació de patrimoni pendent.")
            finish_operation(root, pending)
        existing = read_rows(root)
        records = {record[0]["asset_id"]: record for record in managed_records(existing, brokerage)}
        rows = {}
        for asset_id, expected in versions.items():
            record = records.get(asset_id)
            if record is None:
                raise ValueError("La cartera ja no existeix.")
            stale = managed_snapshot(record)["version"] != expected
            if stale and not save:
                raise ValueError("La cartera ha canviat des que es va obrir l’esborrany. Torna a iniciar l’edició.")
            for name, original in zip(tables, record, strict=True):
                key, columns = TABLE_FIELDS[name]
                values = {
                    field: numeric_changes.get(field, original[field]) for field, _ in columns
                }
                if name == "assets":
                    sync_institution(values, existing["intitutions"])
                fields = {
                    field: value.isoformat() if isinstance(value, datetime) else value
                    for field, value in values.items() if value is not None
                }
                if name == "assets":
                    fields[key] = original[key]
                validate_config(config, name.replace("_", "-"), {"schema_version": 1, name: [fields]})
                updated = original | {field: convert(fields.get(field), kind) for field, kind in columns}
                for field in ("currency", "institution_id", "cash_account_asset_id"):
                    if field in updated and updated[field]:
                        updated[field] = (
                            updated[field].upper() if field == "currency" else str(UUID(updated[field]))
                        )
                if (cash_id := updated.get("cash_account_asset_id")) and cash_id not in existing["assets"]:
                    raise ValueError("El compte d’efectiu vinculat no existeix.")
                if updated != original:
                    if stale:
                        raise ValueError("La cartera ha canviat des que es va obrir l’esborrany. Torna a iniciar l’edició.")
                    updated["updated_at"] = datetime.now(timezone.utc)
                    rows.setdefault(name, []).append(updated)
                    existing[name][original[key]] = updated
        validate_investment_accounts(existing)
        for name, changed in rows.items():
            pa.Table.from_pylist(changed, schema=SCHEMAS[name])
        if save and rows:
            write_operation(root, pending, {"action": "update", "rows": rows})
    return {"saved" if save else "valid": True, "changed": bool(rows)}


BANK_EDIT_FIELDS = {field.name for field in ACCOUNT_SCHEMA} - {"record_id", "asset_id", "last_journal_entry_balance"}
BANK_ASSET_EDIT_FIELDS = {field: "alias" if field == "asset_alias" else field for field in BANK_ASSET_FIELDS}


def bank_snapshot(row: dict, asset: dict) -> dict:
    fields = {key: row.get(key) for key in sorted(BANK_EDIT_FIELDS)}
    fields["asset_id"] = row.get("asset_id")
    fields.update({key: asset.get(column) for key, column in BANK_ASSET_EDIT_FIELDS.items()})
    version = sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()
    return {"record_id": row["record_id"], "version": version, "fields": fields}


def find_bank_records(targets: list[str]) -> dict:
    if len(targets) != 1:
        raise ValueError("Indica un sol compte bancari per editar.")
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    table = open_table(root, "bank_accounts")
    assets = read_rows(root)["assets"]
    identifier = targets[0].strip()
    matches = [
        row for row in (table.to_pyarrow_table().to_pylist() if table is not None else [])
        if identifier.casefold() in {str(row.get(field) or "").casefold()
                                    for field in ("record_id", "asset_id", "alias", "account_holder")}
        or identifier.casefold() == assets.get(row.get("asset_id"), {}).get("alias", "").casefold()
        or normalize_iban(identifier) == row["iban"]
    ]
    if len(matches) != 1:
        return {"target": targets[0], "candidates": [
            {"record_id": row["record_id"], "alias": row.get("alias") or row["account_holder"]}
            for row in matches[:10]
        ]}
    asset = assets.get(matches[0].get("asset_id"), {})
    return {"records": [bank_snapshot(matches[0], asset)]}


def edit_bank_record(versions: dict[str, str], changes: dict, *, save: bool = False) -> dict:
    if len(versions) != 1 or not changes or changes.keys() - (BANK_EDIT_FIELDS | BANK_ASSET_EDIT_FIELDS.keys()):
        raise ValueError("Indica un compte bancari i els camps editables que vols canviar.")
    record_id, expected = next(iter(versions.items()))
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    pending = root / ".patrimony-pending.json"
    with (root / ".patrimony.lock").open("a") as patrimony_lock:
        flock(patrimony_lock, LOCK_EX)
        if pending.exists():
            if not save:
                raise ValueError("Hi ha una operació de patrimoni pendent.")
            finish_operation(root, pending)
        with (root / ".bank_accounts.lock").open("a") as bank_lock:
            flock(bank_lock, LOCK_EX)
            table = DeltaTable(str(root / "bank_accounts"))
            accounts = table.to_pyarrow_table().to_pylist()
            original = next((row for row in accounts if row["record_id"] == record_id), None)
            if original is None:
                raise ValueError("El compte bancari ja no existeix.")
            existing = read_rows(root)
            asset = existing["assets"].get(original.get("asset_id"))
            if asset is None or asset["asset_type"] != "bank_account":
                raise ValueError("Vincula el compte amb el seu actiu abans d’editar-lo.")
            current = bank_snapshot(original, asset)
            values = {key: changes.get(key, original.get(key)) for key in BANK_EDIT_FIELDS}
            bank = {key: value for key, value in values.items() if value is not None}
            bank["record_id"] = record_id
            validate_config(config, "bank-accounts", {"schema_version": 1, "accounts": [bank]})
            values.update({key: value.strip() for key, value in bank.items() if key != "record_id" and isinstance(value, str)})
            values["iban"] = normalize_iban(values["iban"])
            for key in ("bic", "currency"):
                if values[key]:
                    values[key] = values[key].upper()
            if values["is_active"] is None:
                values["is_active"] = True
            if any(row["record_id"] != record_id and normalize_iban(row["iban"]) == values["iban"]
                   for row in accounts):
                raise ValueError("Ja hi ha un altre compte bancari amb aquest IBAN.")
            updated = {key: value for key, value in values.items() if value != original.get(key)}
            asset_values = asset | {column: changes[field] for field, column in BANK_ASSET_EDIT_FIELDS.items()
                                    if field in changes}
            asset_values["currency"] = values["currency"]
            sync_institution(asset_values, existing["intitutions"])
            if "is_active" in updated and "status" not in changes:
                asset_values["status"] = "active" if values["is_active"] else "inactive"
            if "iban" in updated and "external_code" not in changes and asset["external_code"] == original["iban"]:
                asset_values["external_code"] = values["iban"]
            asset_document = {key: value for key, value in asset_values.items()
                              if value is not None and key not in {"created_at", "updated_at"}}
            validate_config(config, "assets", {"schema_version": 1, "assets": [asset_document]})
            for field, kind in TABLE_FIELDS["assets"][1]:
                asset_values[field] = convert(asset_values[field], kind)
            asset_changed = asset_values != asset
            changed = bool(updated or asset_changed)
            if current["version"] != expected and (not save or changed):
                raise ValueError("El compte ha canviat des que es va obrir l’esborrany. Torna a iniciar l’edició.")
            if save and changed:
                if asset_changed:
                    asset_values["updated_at"] = datetime.now(timezone.utc)
                write_operation(root, pending, {
                    "action": "update", "bank_update": {"record_id": record_id, **updated} if updated else None,
                    "rows": {"assets": [asset_values]} if asset_changed else {},
                }, bank_locked=True)
    return {"saved" if save else "valid": True, "changed": changed}


INSTITUTION_TABLE = "intitutions"
INSTITUTION_ID = "intitution_id"
INSTITUTION_NAMES = ("short_name", "official_name")
INSTITUTION_SCHEMA = pa.schema([
    pa.field(field, pa.string(), nullable=False) for field in (INSTITUTION_ID, *INSTITUTION_NAMES)
])


def initialize_institutions(root: Path) -> None:
    write_deltalake(str(root / INSTITUTION_TABLE), pa.Table.from_pylist([], schema=INSTITUTION_SCHEMA),
                    mode="ignore")


def institution_snapshot(row: dict) -> dict:
    fields = {field: row[field] for field in INSTITUTION_NAMES}
    version = sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()
    return {INSTITUTION_ID: row[INSTITUTION_ID], "version": version, "fields": fields}


def find_institutions(targets: list[str]) -> dict:
    if len(targets) != 1:
        raise ValueError("Indica una sola institució per editar.")
    table = open_table(Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"]), INSTITUTION_TABLE)
    target = targets[0].strip().casefold()
    matches = [
        row for row in (table.to_pyarrow_table().to_pylist() if table is not None else [])
        if target in {value.casefold() for value in row.values()}
    ]
    if len(matches) == 1:
        return {"records": [institution_snapshot(matches[0])]}
    return {"target": targets[0], "candidates": [
        {INSTITUTION_ID: row[INSTITUTION_ID], "alias": row["short_name"]} for row in matches[:10]
    ]}


def write_institution(fields: dict, *, save: bool, versions: dict[str, str] | None = None) -> dict:
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    with (root / ".patrimony.lock").open("a") as patrimony, (root / ".institutions.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        flock(patrimony, LOCK_EX)
        table = open_table(root, INSTITUTION_TABLE)
        existing = {
            row[INSTITUTION_ID]: row for row in (table.to_pyarrow_table().to_pylist() if table is not None else [])
        }
        if versions is None:
            row = fields
        else:
            if len(versions) != 1 or not fields or fields.keys() - set(INSTITUTION_NAMES):
                raise ValueError("Indica una institució i els noms que vols modificar.")
            key, version = next(iter(versions.items()))
            if key not in existing:
                raise ValueError("La institució ja no existeix.")
            row = existing[key] | fields
        validate_config(config, "institutions", {"schema_version": 1, INSTITUTION_TABLE: [row]})
        row = {field: value.strip() for field, value in row.items()}
        key = row[INSTITUTION_ID] = str(UUID(row[INSTITUTION_ID]))
        changed = row != existing.get(key)
        if changed and key in existing and (
            versions is None or institution_snapshot(existing[key])["version"] != version
        ):
            raise ValueError("La institució ja existeix o ha canviat. Torna a obrir l’esborrany.")
        if save and changed:
            source = pa.Table.from_pylist([row], schema=INSTITUTION_SCHEMA)
            if versions is None:
                write_deltalake(str(root / INSTITUTION_TABLE), source, mode="append")
            else:
                (table.merge(source, f"target.{INSTITUTION_ID} = source.{INSTITUTION_ID}",
                             source_alias="source", target_alias="target")
                 .when_matched_update_all().execute())
        if save and versions is not None:
            assets = open_table(root, "assets")
            if assets is not None:
                assets.update(
                    predicate=f"institution_id = '{row[INSTITUTION_ID]}'",
                    new_values={"institution_short_name": row["short_name"]},
                )
    return {"saved" if save else "valid": True, "changed": changed}
