import os
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
from deltalake import write_deltalake

# Compose supplies these modules through the financial build context.
financial = Path(__file__).resolve().parents[2] / "ermes-agents/agents/financial-agent"
with patch.object(sys, "path", [*sys.path, str(financial)]):
    from financial_datasets import DatasetRegistry, SelectionUpdateError


class SnapshotTests(unittest.TestCase):
    def test_rules_keep_the_direct_id_under_a_parent(self):
        import json
        from deltalake import DeltaTable

        with TemporaryDirectory() as root, patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=root):
            write_deltalake(root + "/journal_entries", pa.table({
                "record_id": ["a", "b"], "description": ["Market", "Other"],
                "category_id": pa.nulls(2, pa.string()), "category_name": pa.nulls(2, pa.string()),
            }))
            write_deltalake(root + "/categories", pa.table({
                "id": ["root", "food"], "parent_id": [None, "root"],
                "name": ["Despeses", "Food"], "is_active": [True, True],
            }))
            rule = dict(enabled=True, priority=1, when=dict(field="description", op="eq", value="Market"),
                        then=dict(category_id="food"))
            document = json.dumps(dict(schema_version=1, rules=[rule]))
            write_deltalake(root + "/category_rules", pa.table({"revision":[1], "rules_json":[document]}))
            registry = DatasetRegistry(track_journal_rows=True)
            source = registry.create("SELECT * FROM journal_entries")
            result = registry.auto_categorize_journal_entries(source["id"])
            self.assertEqual(result["updated_rows"], 1)
            rows = DeltaTable(root + "/journal_entries").to_pyarrow_table().to_pylist()
            self.assertEqual({r["record_id"]: r["category_id"] for r in rows}, {"a":"food", "b":None})

    def test_retention_and_compatibility(self):
        with TemporaryDirectory() as root, patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=root):
            rows = pa.table({"amount": list(range(201))})
            write_deltalake(root + "/journal_entries", rows)
            registry = DatasetRegistry(track_journal_rows=True)
            query = "SELECT * FROM journal_entries ORDER BY amount"
            source = registry.create(query)
            self.assertTrue(source["truncated"])
            self.assertEqual(source["result_kind"], "journal_rows")
            aggregate = registry.create("SELECT COUNT(*) FROM journal_entries", selection_id=source["id"])
            self.assertEqual(aggregate["rows"], [["200"]])
            self.assertTrue(aggregate["source_truncated"])
            self.assertEqual(aggregate["result_kind"], "table")
            with self.assertRaises(SelectionUpdateError):
                registry.create(query, selection_id=aggregate["id"])
            with self.assertRaisesRegex(SelectionUpdateError, "trunc"):
                registry.auto_categorize_journal_entries(source["id"])
            with self.assertRaisesRegex(SelectionUpdateError, "trunc"):
                registry.assign_journal_category_by_selection(source["id"], "Demo")
            small = registry.create(query + " LIMIT 2")
            write_deltalake(root + "/journal_entries", rows, mode="append")
            with self.assertRaisesRegex(SelectionUpdateError, "changed"):
                registry.assign_journal_category_by_selection(small["id"], "Demo")

    def test_workspace_subset_is_atomic_and_version_bound(self):
        from deltalake import DeltaTable
        with TemporaryDirectory() as root, patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=root):
            path = root + "/journal_entries"
            write_deltalake(path, pa.table({
                "record_id": ["a", "b", "c", "d"], "category_id": pa.nulls(4, pa.string()),
                "category_name": pa.nulls(4, pa.string()),
            }))
            write_deltalake(root + "/categories", pa.table({
                "id": ["x", "y"], "name": ["Food", "Old"], "is_active": [True, False],
            }))
            registry = DatasetRegistry(track_journal_rows=True)
            source = registry.create("SELECT * FROM journal_entries WHERE record_id <> 'd'")
            def apply(ids, category="x", label="Food"):
                return registry.assign_journal_category_by_selection(source["id"], category, ids, label)

            for ids in ([], ["a", "a"], ["a", "d"], ["missing"]):
                with self.assertRaises(SelectionUpdateError):
                    apply(ids)
            with self.assertRaises(SelectionUpdateError):
                apply(["a"], "y", "Old")
            with self.assertRaises(SelectionUpdateError):
                apply(["a"], label="Renamed")
            self.assertEqual(apply(["a", "c"])["updated_rows"], 2)
            records = DeltaTable(path).to_pyarrow_table().to_pylist()
            self.assertEqual({r["record_id"]: r["category_id"] for r in records},
                             {"a": "x", "b": None, "c": "x", "d": None})
            with self.assertRaisesRegex(SelectionUpdateError, "changed"):
                apply(["b"])

    def test_multiple_categories_commit_once_or_not_at_all(self):
        from deltalake import DeltaTable
        with TemporaryDirectory() as root, patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=root):
            path = root + "/journal_entries"
            write_deltalake(path, pa.table({
                "record_id": ["a", "b", "c", "d"], "category_id": ["x", None, None, "y"],
                "category_name": ["Food", None, None, "Travel"],
            }))
            write_deltalake(root + "/categories", pa.table({
                "id": ["x", "y"], "name": ["Food", "Travel"], "is_active": [True, True],
            }))
            registry = DatasetRegistry(track_journal_rows=True)
            source = registry.create("SELECT * FROM journal_entries WHERE record_id <> 'd'")
            changes = [dict(key="a", previous="x", value="y", label="Travel"),
                       dict(key="b", previous="", value="x", label="Food"),
                       dict(key="c", previous="", value="x", label="Food")]
            for bad in (dict(key="b"), dict(key="d"), dict(previous="x"), dict(label="Renamed"), dict(value="z")):
                with self.assertRaises(SelectionUpdateError):
                    registry.assign_journal_categories(source["id"], changes[:2] + [dict(changes[2], **bad)])
                self.assertEqual(DeltaTable(path).version(), 0)
            result = registry.assign_journal_categories(source["id"], changes)
            self.assertEqual(result["updated_rows"], 3)
            self.assertEqual(DeltaTable(path).version(), 1)
            rows = DeltaTable(path).to_pyarrow_table().to_pylist()
            self.assertEqual({r["record_id"]: r["category_name"] for r in rows},
                             {"a": "Travel", "b": "Food", "c": "Food", "d": "Travel"})
            with self.assertRaisesRegex(SelectionUpdateError, "changed"):
                registry.assign_journal_categories(source["id"], changes)

    def test_same_version_restore_invalidates_previous_selection(self):
        from delta_backups import Archives
        with TemporaryDirectory() as root:
            base = Path(root)
            roots = {name: base / name for name in ("financial", "mcp")}
            for path in roots.values():
                path.mkdir()
            (base / "backups").mkdir()
            write_deltalake(str(roots["financial"] / "journal_entries"), pa.table({"amount": [1]}))
            with patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=str(roots["financial"])):
                registry = DatasetRegistry(track_journal_rows=True)
                retained = registry.create("SELECT * FROM journal_entries")
                backups = Archives(base / "backups", roots)
                create = backups.run("s", "create")
                package = backups.run("s", "confirm", token=create["token"])["package"]
                restore = backups.run("s", "restore", package=package)
                backups.run("s", "confirm", token=restore["token"])
                with self.assertRaisesRegex(SelectionUpdateError, "changed"):
                    with registry.journal_selection_for_update(retained["id"]):
                        self.fail("A selection from before the restore was accepted")
