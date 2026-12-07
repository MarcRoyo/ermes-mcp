import json
import os
from decimal import Decimal
from fcntl import LOCK_EX, flock
from pathlib import Path

from deltalake import DeltaTable
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from bank_accounts import normalize_iban
from financial_ids import asset_alias
from patrimony_admin import FORMAT_CHECKER, finish_operation, plan_import, read_rows, write_operation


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
