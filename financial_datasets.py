from __future__ import annotations

import os
import re
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass
from fcntl import LOCK_EX, flock
from pathlib import Path
from threading import Lock, Timer
from uuid import UUID, uuid4

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import sqlglot
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from sqlglot import exp

from category_rule_evaluator import load_rules, matching_categories
from bank_accounts import ACCOUNT_SCHEMA
from patrimony_admin import SCHEMAS


TABLES = frozenset({
    "journal_entries", "categories", "bank_accounts", "financial_goals", "assets", "liabilities", "intitutions",
    "investment_accounts", "managed_investment_accounts", "brokerage_investment_accounts",
})
JOURNAL_LIST_COLUMNS = (
    "operation_date", "description", "amount", "record_id", "import_id", "balance", "category_name",
)
MAX_RESULTS = 200
MAX_DATASETS = 100
SQL_TIMEOUT = 5
ROW_POSITION = "__ermes_journal_row_position"
ALLOWED_FUNCTIONS = {
    "ABS", "AND", "AVG", "CASE", "CAST", "COALESCE", "CONTAINS", "COUNT",
    "DATE_TRUNC", "EXTRACT", "GREATEST", "IF", "LEAST", "LENGTH", "LOWER",
    "MAX", "MIN", "NULLIF", "OR", "ROUND", "STRFTIME", "SUM", "TIMESTAMP_TRUNC",
    "TRIM", "UPPER",
}


def validated_query(sql: str) -> tuple[exp.Select, set[str]]:
    fenced = re.fullmatch(r"```(?:sql)?\s*(.*?)\s*```", sql.strip(), flags=re.DOTALL | re.IGNORECASE)
    statements = sqlglot.parse(fenced[1] if fenced else sql, read="duckdb")
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Expected one SELECT statement")

    query = statements[0]
    source = query.args.get("from_")
    relations = [source.this] if source else []
    relations.extend(join.this for join in query.args.get("joins", []))
    if (
        not relations
        or any(
            not isinstance(table, exp.Table)
            or not isinstance(table.this, exp.Identifier)
            or table.name.casefold() not in TABLES
            or table.db
            or table.catalog
            for table in relations
        )
        or query.find(exp.With, exp.Subquery, exp.Into, exp.SetOperation)
    ):
        raise ValueError("SELECT references an unsupported financial table")

    for function in query.find_all(exp.Func):
        name = function.name.upper() if isinstance(function, exp.Anonymous) else function.sql_name()
        if name not in ALLOWED_FUNCTIONS:
            raise ValueError("Unsupported SQL function")
    return query, {table.name.casefold() for table in relations}


def read_table(delta: DeltaTable, name: str) -> pa.Table:
    table = delta.to_pyarrow_table()
    if name == "journal_entries":
        for column in ("category_id", "category_name", "record_id", "import_id"):
            if column not in table.column_names:
                table = table.append_column(column, pa.nulls(table.num_rows, type=pa.string()))
    if name == "bank_accounts":
        for column in ("asset_id", "last_journal_entry_balance"):
            if column not in table.column_names:
                table = table.append_column(column, pa.nulls(table.num_rows, type=ACCOUNT_SCHEMA.field(column).type))
    return table


class SelectionUpdateError(ValueError):
    pass


@dataclass(frozen=True)
class JournalSelection:
    version: int
    directory: int
    keys: tuple[tuple, ...]
    rows: pa.Table


def journal_row_keys(table: pa.Table):
    return zip(*(column.to_pylist() for column in table.columns))


def can_update_journal_rows(query: exp.Select, sources: set[str]) -> bool:
    return (
        sources == {"journal_entries"}
        and not any(query.args.get(key) for key in ("joins", "distinct", "group", "having", "qualify"))
        and not query.find(exp.AggFunc, exp.Window)
        and all(identifier.name.casefold() != ROW_POSITION for identifier in query.find_all(exp.Identifier))
    )


class DatasetRegistry:
    def __init__(self, *, track_journal_rows: bool = False):
        self._track_journal_rows = track_journal_rows
        self._datasets: dict[str, tuple[dict, JournalSelection | None]] = {}
        self._lock = Lock()

    def create(self, sql: str, *, selection_id: str | None = None) -> dict:
        query, sources = validated_query(sql)
        selected_rows = None
        source_truncated = False
        if selection_id is not None:
            with self._lock:
                entry = self._datasets.get(selection_id)
            if entry is None or entry[1] is None or sources != {"journal_entries"}:
                raise SelectionUpdateError("Select individual journal entries again before grouping them.")
            selected_rows = entry[1].rows
            source_truncated = entry[0]["truncated"]

        limit = query.args.get("limit")
        if limit is not None and (
            not isinstance(limit.expression, exp.Literal) or not limit.expression.is_int
        ):
            raise ValueError("Expected a numeric LIMIT")
        if limit is None or int(limit.expression.this) > MAX_RESULTS:
            query = query.limit(MAX_RESULTS + 1)

        root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
        track_rows = self._track_journal_rows and selected_rows is None and can_update_journal_rows(query, sources)
        journal_snapshot = None
        with closing(duckdb.connect(config={
            "enable_external_access": "false",
            "threads": "2",
            "memory_limit": "256MB",
        })) as connection:
            for name in sources:
                if selected_rows is None:
                    try:
                        if track_rows:
                            directory = (root / name).stat().st_ino if (root / name).exists() else None
                        delta = DeltaTable(str(root / name))
                    except TableNotFoundError:
                        if name != "assets" or "bank_accounts" not in sources:
                            raise
                        table = pa.Table.from_pylist([], schema=SCHEMAS["assets"])
                    else:
                        table = read_table(delta, name)
                else:
                    table = selected_rows
                if track_rows:
                    journal_snapshot = table
                    version = delta.version()
                    table = table.append_column(ROW_POSITION, pa.array(range(table.num_rows), type=pa.int64()))
                    query = query.select(ROW_POSITION)
                if name == "journal_entries":
                    table = table.select(
                        [column for column in JOURNAL_LIST_COLUMNS if column in table.column_names]
                        + [column for column in table.column_names if column not in JOURNAL_LIST_COLUMNS]
                    )
                connection.register(name, table)
            timer = Timer(SQL_TIMEOUT, connection.interrupt)
            timer.start()
            try:
                result = connection.execute(query.sql(dialect="duckdb")).fetch_arrow_table()
            finally:
                timer.cancel()
                timer.join()

        dataset_id = str(uuid4())
        visible = result.slice(0, MAX_RESULTS)
        journal_selection = None
        if journal_snapshot is not None:
            positions = visible.column(visible.num_columns - 1)
            selected = journal_snapshot.take(positions)
            journal_selection = JournalSelection(version, directory, tuple(journal_row_keys(selected)), selected)
            visible = visible.select([
                index for index, name in enumerate(visible.column_names) if name != ROW_POSITION
            ])
        columns = [column.to_pylist() for column in visible.columns]
        rows = [[None if cell is None else str(cell) for cell in row] for row in zip(*columns)]
        dataset = {
            "id": dataset_id,
            "columns": visible.column_names,
            "rows": rows,
            "row_count": len(rows),
            "truncated": result.num_rows > MAX_RESULTS,
            "source_truncated": source_truncated,
            "result_kind": "journal_rows" if journal_selection is not None else "table",
        }
        with self._lock:
            if len(self._datasets) == MAX_DATASETS:
                del self._datasets[next(iter(self._datasets))]
            self._datasets[dataset_id] = (dataset, journal_selection)
        return dataset

    def get(self, result_id: str) -> dict | None:
        with self._lock:
            entry = self._datasets.get(result_id)
            return entry[0] if entry is not None else None

    def list(self) -> list[dict]:
        with self._lock:
            return [
                {key: value for key, value in dataset.items() if key != "rows"}
                for dataset, _ in self._datasets.values()
            ]

    @contextmanager
    def journal_selection_for_update(self, selection_id: str):
        with self._lock:
            entry = self._datasets.get(selection_id)
        if entry is None:
            raise SelectionUpdateError("The data selection does not exist or has expired. Select the journal entries again.")
        dataset, selection = entry
        if dataset["truncated"]:
            raise SelectionUpdateError("The selection is truncated. Narrow the query before updating journal entries.")
        if selection is None or not selection.keys:
            raise SelectionUpdateError("Select individual journal entries before assigning a category.")

        root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
        path = str(root / "journal_entries")
        # Coordinate with statement imports before checking the version and committing.
        with (root / ".journal_entries.lock").open("a") as lock:
            flock(lock, LOCK_EX)
            journal = DeltaTable(path)
            if journal.version() != selection.version or Path(path).stat().st_ino != selection.directory:
                raise SelectionUpdateError("Journal entries have changed. Select the rows again before assigning a category.")
            table = read_table(journal, "journal_entries")
            remaining = Counter(selection.keys)
            mask = []
            for key in journal_row_keys(table):
                selected = remaining[key] > 0
                mask.append(selected)
                if selected:
                    remaining[key] -= 1
            if any(remaining.values()):
                raise SelectionUpdateError("The selected rows could not be matched. Select the journal entries again.")
            yield root, journal, table, mask

    def assign_journal_category_by_selection(self, selection_id: str, category: str,
                                             record_ids: list[str] | None = None,
                                             expected_name: str | None = None) -> dict:
        with self.journal_selection_for_update(selection_id) as (root, journal, table, mask):
            target = self._resolve_category(root, category)
            if record_ids is not None or expected_name is not None:
                # A workspace request must never fall back to updating the whole selection.
                if (not record_ids or len(record_ids) > MAX_RESULTS or len(set(record_ids)) != len(record_ids)
                        or target["id"] != category or expected_name != target["name"] or not target["is_active"]):
                    raise SelectionUpdateError("Invalid selection or category. Refresh the workspace.")
                wanted = set(record_ids)
                ids = table["record_id"].to_pylist()
                counts = Counter(ids)
                if any(counts[key] != 1 for key in wanted):
                    raise SelectionUpdateError("Missing or ambiguous record.")
                mask = [included and key in wanted for included, key in zip(mask, ids)]
                if sum(mask) != len(wanted) or any(
                    selected and value is not None for selected, value in zip(mask, table["category_id"].to_pylist())
                ):
                    raise SelectionUpdateError("Select uncategorized records from this result only.")
            return self._assign_category(journal, table, mask, target)

    def assign_journal_categories(self, selection_id: str, changes: list[dict]) -> dict:
        """Validate every row and target before committing one version of the journal."""
        with self.journal_selection_for_update(selection_id) as (root, journal, table, mask):
            if not 1 <= len(changes) <= MAX_RESULTS:
                raise SelectionUpdateError("Invalid change count.")
            ids = table["record_id"].to_pylist()
            counts = Counter(ids)
            positions = {key: i for i, key in enumerate(ids) if mask[i] and counts[key] == 1 and key}
            catalog = DeltaTable(str(root / "categories")).to_pyarrow_table(columns=["id", "name", "is_active"])
            catalog_ids = Counter(catalog["id"].to_pylist())
            active = {row["id"]: row["name"] for row in catalog.to_pylist()
                      if row["is_active"] and catalog_ids[row["id"]] == 1}
            category_ids = table["category_id"].to_pylist()
            names = table["category_name"].to_pylist()
            totals = Counter()
            for change in changes:
                index = positions.pop(change["key"], None)
                target = change["value"]
                if index is None or target not in active or active[target] != change["label"]:
                    raise SelectionUpdateError("Invalid record or changed category. Refresh the workspace.")
                if (category_ids[index] or "") != change["previous"] or category_ids[index] == target:
                    raise SelectionUpdateError("The original category does not match the requested change.")
                category_ids[index], names[index] = target, active[target]
                totals[target] += 1
            for column, values in (("category_id", category_ids), ("category_name", names)):
                table = table.set_column(table.schema.get_field_index(column), column, pa.array(values, pa.string()))
            write_deltalake(journal, table, mode="overwrite", schema_mode="merge")
            return {"updated_rows": len(changes), "categories": [
                {"category_name": active[key], "updated_rows": count} for key, count in totals.items()
            ]}

    def assign_journal_category_by_record_id(self, record_id: UUID, category: str) -> dict:
        root = Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"])
        with (root / ".journal_entries.lock").open("a") as lock:
            flock(lock, LOCK_EX)
            target = self._resolve_category(root, category)
            try:
                journal = DeltaTable(str(root / "journal_entries"))
            except TableNotFoundError as exc:
                raise SelectionUpdateError("There are no journal entries yet.") from exc
            table = read_table(journal, "journal_entries")
            mask = pc.fill_null(pc.equal(table["record_id"], str(record_id)), False).to_pylist()
            count = sum(mask)
            if count != 1:
                raise SelectionUpdateError(
                    "More than one journal entry has that record ID."
                    if count else "No journal entry has that record ID."
                )
            return self._assign_category(journal, table, mask, target)

    @staticmethod
    def _resolve_category(root: Path, category: str) -> dict:
        try:
            categories = DeltaTable(str(root / "categories")).to_pyarrow_table()
        except TableNotFoundError as exc:
            raise SelectionUpdateError("There are no categories yet.") from exc
        category = category.strip().casefold()
        records = categories.to_pylist()
        matches = [row for row in records if row["id"].casefold() == category]
        if not matches:
            matches = [row for row in records if row["name"].strip().casefold() == category]
        if len(matches) != 1:
            raise SelectionUpdateError(
                "More than one category has that name. Specify its ID."
                if matches else "The specified category does not exist."
            )
        if not matches[0].get("is_active", True):
            raise SelectionUpdateError("The category is archived.")
        return matches[0]

    @staticmethod
    def _assign_category(journal: DeltaTable, table: pa.Table, mask: list[bool], target: dict) -> dict:
        selected_rows = pa.array(mask)
        for column, value in (("category_id", target["id"]), ("category_name", target["name"])):
            values = pc.if_else(selected_rows, pa.scalar(value), table[column])
            table = table.set_column(table.schema.get_field_index(column), column, values)
        write_deltalake(journal, table, mode="overwrite", schema_mode="merge")
        return {"updated_rows": sum(mask), "category_id": target["id"], "category_name": target["name"]}

    def auto_categorize_journal_entries(self, selection_id: str) -> dict:
        with self.journal_selection_for_update(selection_id) as (root, journal, table, mask):
            try:
                rules, skipped = load_rules(DeltaTable(str(root / "category_rules")))
            except TableNotFoundError as exc:
                raise SelectionUpdateError("No category rules have been published.") from exc
            if not rules:
                raise SelectionUpdateError("No enabled deterministic category rules have been published.")
            try:
                catalog = DeltaTable(str(root / "categories")).to_pyarrow_table(
                    columns=["id", "name", "is_active"],
                )
            except TableNotFoundError as exc:
                raise SelectionUpdateError("There are no categories yet.") from exc

            active = {row["id"].casefold(): row for row in catalog.to_pylist() if row["is_active"]}
            unavailable = {category for _, category, _ in rules} - active.keys()
            if unavailable:
                raise SelectionUpdateError(
                    "Some deterministic rules reference unavailable categories. Update and republish the rules."
                )

            positions = [index for index, selected in enumerate(mask) if selected]
            assigned = {}
            conflicts = already_categorized = unmatched = 0
            for index, row in zip(positions, table.take(positions).to_pylist(), strict=True):
                if row["category_id"] is not None or row["category_name"] is not None:
                    already_categorized += 1
                    continue
                matches = matching_categories(row, rules)
                if len(matches) == 1:
                    assigned[index] = active[matches.pop()]
                elif matches:
                    conflicts += 1
                else:
                    unmatched += 1

            if assigned:
                for column, field in (("category_id", "id"), ("category_name", "name")):
                    values = table[column].to_pylist()
                    for index, category in assigned.items():
                        values[index] = category[field]
                    table = table.set_column(table.schema.get_field_index(column), column, pa.array(values, pa.string()))
                write_deltalake(journal, table, mode="overwrite", schema_mode="merge")

        return {
            "updated_rows": len(assigned),
            "already_categorized_rows": already_categorized,
            "unmatched_rows": unmatched,
            "conflicting_rows": conflicts,
            "skipped_inference_rules": skipped,
        }
