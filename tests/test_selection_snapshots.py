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
