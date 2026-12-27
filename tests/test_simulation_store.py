import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import pyarrow as pa
from deltalake import write_deltalake

sys.path.append(str(Path(__file__).resolve().parents[2] / "ermes-agents/agents/financial-agent"))
import simulation_store as db
from financial_goals import rows, save_goal
from financial_ids import uuid7
from projection_engine import project
from simulation_contract import Inputs, signed, summary, utc


class StoreTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        key = self.root / "key"
        key.write_bytes(b"fixture" * 7)
        env = patch.dict(
            os.environ,
            ERMES_FINANCIAL_DATA_ROOT=folder.name,
            ERMES_FORM_TOKEN_FILE=str(key),
            ERMES_LOGIN_USER="fixture",
        )
        env.start()
        self.addCleanup(env.stop)
        self.owner = "authenticated:fixture"
        self.goal = uuid7(datetime.now(timezone.utc))
        save_goal(self.root, dict(name="Demo", target_value="500", target_currency="EUR"), self.goal)
        self.before = rows(self.root, "financial_goals")
        g = {
            k: str(v) if v is not None else None
            for k, v in self.before[0].items()
            if k not in ("created_at", "plan", "description", "warning_tolerance")
        }
        inputs = Inputs(
            opening="100",
            monthly="50",
            target="500",
            currency="EUR",
            months="24",
            rate="5",
            inflation="",
            basis="fixed_nominal",
            confirmed="yes",
            start="2026-01-31",
            deadline="2027-01-31",
        )
        r = project(inputs.projection(self.goal))
        provenance = {
            k: dict(
                amount=v,
                original=v,
                currency="EUR",
                retrieved=utc(),
                confirmed_at=utc(),
                source="manual",
                overridden=False,
                method="input",
            )
            for k, v in inputs.model_dump().items()
            if k in ("monthly", "target", "opening")
        }
        self.config = dict(
            schema_version=1,
            goal=g,
            inputs=inputs.model_dump(),
            result=summary(r),
            fingerprint=r.fingerprint,
            policy=r.inputs.policy,
            engine=r.engine,
            provenance=provenance,
        )

    def form(self, op="create", record=None, **extra):
        fields = dict(
            request=str(uuid4()),
            execution=str(uuid4()),
            name="Demo",
            goal=self.goal,
            config=self.config,
            id=record and record["id"],
            revision=record and record["revision"],
        )
        return signed(self.owner, op, **{**fields, **extra})

    def test_lifecycle(self):
        db.migrate()
        db.migrate()
        action = self.form()
        first = db.write(action)
        self.assertEqual(first, db.write(action))
        self.assertEqual(UUID(first["id"]).version, 7)
        self.assertEqual(db.read(signed(self.owner, "list", goal=self.goal))["items"], [first])
        second = db.write(self.form("update", first, name="Changed"))
        with self.assertRaises(ValueError):
            db.write(self.form("update", first))
        copy = db.write(self.form("duplicate", second))
        self.assertNotEqual(second["id"], copy["id"])
        archived = db.write(self.form("archive", second))
        self.assertEqual(db.read(signed(self.owner, "list", status="active"))["items"], [copy])
        restored = db.write(self.form("restore", archived))
        self.assertEqual(restored["revision"], 4)
        self.assertEqual(restored["config"], first["config"])
        self.assertEqual(rows(self.root, "financial_goals"), self.before)

    def test_rejection(self):
        db.migrate()
        for request in (
            self.form(goal=str(uuid4())),
            self.form(config=dict(self.config, schema_version=2)),
            self.form(config=dict(self.config, fingerprint="bad")),
            dict(self.form(), signature="bad"),
            signed("authenticated:other", "create"),
        ):
            with self.assertRaises(ValueError):
                db.write(request)
        with self.assertRaises(ValueError):
            db.read(signed("authenticated:other", "list"))
        self.assertFalse(db.latest(self.owner))

    def test_race(self):
        db.migrate()
        first = db.write(self.form())

        def attempt(_):
            try:
                return db.write(self.form("update", first))
            except ValueError:
                return None

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(bool(x) for x in pool.map(attempt, range(2))), 1)

    def test_invalid_schema(self):
        write_deltalake(str(self.root / db.TABLE), pa.table({"other": [1]}))
        with self.assertRaises(ValueError):
            db.migrate()

    def test_reference_scope_and_revision(self):
        goal = self.config["goal"]
        for owner, changes in (
            ("other", {}),
            ("fixture", {"scope_id": "fake"}),
            ("fixture", {"target_value": "9000"}),
        ):
            with self.assertRaises(ValueError):
                db.reference(
                    signed("authenticated:" + owner, "valuation", goal=dict(goal, **changes), currency="EUR")
                )
        self.assertIsNone(
            db.reference(signed(self.owner, "valuation", goal=goal, currency="EUR"))["evidence"]
        )
