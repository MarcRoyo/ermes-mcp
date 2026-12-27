import os
import unittest
from uuid import uuid4
from unittest.mock import patch

import test_simulation_store as fixture
import planning_store as store
from simulation_contract import signed
from planning import Context, Capacity, Limit, Resource
from financial_goals import rows


class PlanningStore(unittest.TestCase):
    def setUp(self):
        fixture.StoreTests.setUp(self)
        self.env = patch.dict(os.environ, ERMES_REPORT_CURRENCY="EUR")
        self.env.start()
        self.addCleanup(self.env.stop)
        store.migrate()
        store.migrate()
        self.context = Context(
            currency="EUR", capacity=Capacity(start="2026-01-01", surplus="300", margin="20", confirmed="yes")
        )

    def form(self, op="create", item=None, **overrides):
        data = dict(
            name="Plan",
            request=str(uuid4()),
            execution=str(uuid4()),
            confirmed=True,
            context=self.context.model_dump(),
            id=item and item["id"],
            revision=item and item["revision"],
        )
        return signed(self.owner, "context_" + op, **{**data, **overrides})

    def test_revision(self):
        command = self.form()
        first = store.write(command)
        self.assertEqual(store.write(command), first)
        self.context.capacity.surplus = "500"
        second = store.write(self.form("update", first))
        with self.assertRaises(ValueError):
            store.write(self.form("update", first))
        archived = store.write(self.form("archive", second))
        restored = store.write(self.form("restore", archived))
        self.assertEqual(restored["revision"], 4)
        self.assertEqual(restored["context"]["capacity"]["surplus"], "500")
        self.assertEqual(first["context"]["capacity"]["surplus"], "300")
        self.assertEqual(len(rows(self.root, store.TABLE)), 4)
        self.assertEqual(rows(self.root, "financial_goals"), self.before)

    def test_scope_and_integrity(self):
        with self.assertRaises(ValueError):
            store.read(signed("authenticated:other", "contexts"))
        with self.assertRaises(ValueError):
            store.write(self.form(confirmed=False))
        r = Resource(
            key="unknown",
            name="A",
            kind="bank_account",
            currency="EUR",
            quality="observed",
            provenance="bank",
            value="300",
            effective="2026-01-01",
        )
        self.context.limits = [
            Limit(resource=r, amount="100", ownership="100", liquidity="cash", protected="0", confirmed="yes")
        ]
        with self.assertRaises(ValueError):
            store.write(self.form())
        self.assertFalse(store.latest(self.owner))

    def test_changed_observation(self):
        from datetime import date
        from planning_workspace import overview
        from goal_projection import SHEET

        r = Resource(
            key="a",
            name="A",
            kind="bank_account",
            currency="EUR",
            quality="observed",
            provenance="bank",
            account="b",
            value="300",
            effective=str(date.today()),
        )
        self.context.limits = [
            Limit(resource=r, amount="100", ownership="100", liquidity="cash", protected="0", confirmed="yes")
        ]
        with patch.object(store, "catalogue", return_value=[r]):
            saved = store.write(self.form())
        changed = r.model_copy(update={"value": "80"})
        with patch.object(store, "catalogue", return_value=[changed]):
            with self.assertRaises(ValueError):
                store.write(self.form("update", saved))
        state = dict(saved, page="resources", currency="EUR", catalogue=[changed.model_dump()])
        table = overview(state, date.today())[1]
        self.assertIn("above_limit", table["rows"][0])
        self.assertIn("Desada 300", str(table[SHEET]["notes"]))
        self.assertEqual(len(rows(self.root, store.TABLE)), 1)

    def test_deficit_reference(self):
        from uuid import uuid4
        import pyarrow as pa
        from deltalake import write_deltalake
        from monthly import save_month

        category = str(uuid4())
        write_deltalake(
            str(self.root / "categories"),
            pa.Table.from_pylist(
                [dict(id=category, name="Food", type="EXPENSE", is_active=True, sort_order=1, description="")]
            ),
        )
        save_month(
            self.root,
            dict(
                period="2027-01",
                scope="global",
                currency="EUR",
                revision="",
                input="100.00",
                values={category: "150.00"},
            ),
        )
        response = store.read(signed(self.owner, "capacity_budget", period="2027-01"))
        self.assertEqual(response["evidence"]["original"], "-50.00")
        self.assertIsNone(store.read(signed(self.owner, "capacity_budget", period="2027-02"))["evidence"])
