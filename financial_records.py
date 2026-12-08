import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from fcntl import LOCK_EX, flock
from pathlib import Path
from uuid import UUID

import pyarrow as pa

from deltalake import DeltaTable
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from bank_accounts import normalize_iban
from financial_ids import asset_alias
from patrimony_admin import (
    FORMAT_CHECKER, SCHEMAS, TABLE_FIELDS, convert, finish_operation, plan_import, read_rows,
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
        description = bank.pop("description", None)
        alias = bank.pop("asset_alias", None)
        validate_config(config, "bank-accounts", {"schema_version": 1, "accounts": [bank]})
        bank = {key: value.strip() if isinstance(value, str) else value for key, value in bank.items()}
        bank["iban"] = normalize_iban(bank["iban"])
        bank.setdefault("is_active", True)
        for key in ("bic", "currency"):
            if key in bank:
                bank[key] = bank[key].upper()
        description = description or bank.get("alias") or bank["account_holder"]
        asset = {
            "asset_id": asset_id,
            "alias": alias or asset_alias(description),
            "description": description,
            "asset_type": "bank_account",
            "status": "active" if bank["is_active"] else "inactive",
            "external_code": bank["iban"],
        }
        if "currency" in bank:
            asset["currency"] = bank["currency"]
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
        bank_path = root / "bank_accounts"
        if bank_path.is_dir() and DeltaTable.is_deltatable(str(bank_path)):
            accounts = DeltaTable(str(bank_path)).to_pyarrow_table(filters=[("iban", "=", bank["iban"])])
            if any(
                row.get(key) != value
                for row in accounts.to_pylist() for key, value in bank.items()
            ):
                raise ValueError("Ja hi ha un compte bancari amb aquest IBAN i dades diferents.")
        for asset in existing["assets"].values():
            if asset["asset_type"] == "bank_account" and asset["external_code"] == bank["iban"]:
                if any(asset[key] != value for key, value in document["assets"][0].items()):
                    raise ValueError("Ja hi ha un actiu bancari amb aquest IBAN i dades diferents.")
    return plan_import(document, existing)


def validate_financial_record(kind: str, fields: dict) -> dict:
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    config = Path(os.environ["ERMES_FINANCIAL_CONFIG_ROOT"])
    document, bank = prepare_records(kind, fields, config)
    plan_financial_record(root, document, bank)
    return {"valid": True}


def save_financial_record(kind: str, fields: dict) -> dict:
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


MANAGED_TABLES = ("assets", "investment_accounts", "managed_investment_accounts")
FIXED_FIELDS = {"asset_id", "investment_account_id", "asset_type", "investment_account_type"}


def managed_records(existing: dict):
    assets, accounts, managed = (existing[name] for name in MANAGED_TABLES)
    for subtype in managed.values():
        account = accounts[subtype["investment_account_id"]]
        yield assets[account["asset_id"]], account, subtype


def managed_snapshot(record: tuple) -> dict:
    asset, account, subtype = record
    fields = {
        field: row[field]
        for name, row in zip(MANAGED_TABLES, record, strict=True)
        for field, _ in TABLE_FIELDS[name][1]
    }
    version = sha256(json.dumps(record, sort_keys=True, default=str).encode()).hexdigest()
    return json.loads(json.dumps({"asset_id": asset["asset_id"], "version": version, "fields": fields}, default=str))


def find_managed_records(targets: list[str]) -> dict:
    root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
    with (root / ".patrimony.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if (root / ".patrimony-pending.json").exists():
            raise ValueError("Hi ha una operació de patrimoni pendent.")
        records = list(managed_records(read_rows(root)))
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


def edit_managed_records(versions: dict[str, str], changes: dict, *, save: bool = False) -> dict:
    if not versions or not changes:
        raise ValueError("Indica almenys una cartera i un camp per modificar.")
    editable = {
        field for name in MANAGED_TABLES for field, _ in TABLE_FIELDS[name][1]
    } - FIXED_FIELDS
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
        records = {record[0]["asset_id"]: record for record in managed_records(existing)}
        rows = {}
        for asset_id, expected in versions.items():
            record = records.get(asset_id)
            if record is None:
                raise ValueError("La cartera ja no existeix.")
            stale = managed_snapshot(record)["version"] != expected
            if stale and not save:
                raise ValueError("La cartera ha canviat des que es va obrir l’esborrany. Torna a iniciar l’edició.")
            for name, original in zip(MANAGED_TABLES, record, strict=True):
                key, columns = TABLE_FIELDS[name]
                values = {
                    field: numeric_changes.get(field, original[field]) for field, _ in columns
                }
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
