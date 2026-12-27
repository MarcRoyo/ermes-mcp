import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4, UUID
import pyarrow as pa
from deltalake import write_deltalake
import test_planning_store as fixture
import planning_store as contexts
import plan_store as db
from coordinated import Plan, Partition, Target, project
from planning import manual, Limit
from simulation_contract import signed
from datetime import date


class Plans(unittest.TestCase):
    def setUp(self):
        fixture.PlanningStore.setUp(self)
        r = manual("fixture", "300", "EUR", date(2026, 1, 1))
        self.context.limits = [
            Limit(resource=r, amount="300", protected="0", liquidity="cash", ownership="100", confirmed="yes")
        ]
        self.item = contexts.write(fixture.PlanningStore.form(self))
        self.plan = Plan(
            context_id=self.item["id"],
            revision=1,
            context=self.context,
            start="2026-01-01",
            months=24,
            targets=[
                Target(goal=self.config["goal"], behavior="accumulate", amount="500", deadline="2027-01-31")
            ],
            pools=[Partition(key="A", resource=r.key, goal=self.goal, opening="100", rate="0")],
        )

    def command(self, op="create", item=None, **change):
        args = dict(
            request=str(uuid4()),
            execution=str(uuid4()),
            confirmed=True,
            id=item and item["id"],
            revision=item and item["revision"],
            plan=self.plan.model_dump(),
            name="Draft",
            description="Test",
            summary=json.loads(json.dumps(project(self.plan)["summary"], default=str)),
        )
        return signed(self.owner, "plan_" + op, **{**args, **change})

    def test_history(self):
        db.migrate()
        db.migrate()
        cmd = self.command()
        first = db.write(cmd)
        self.assertEqual(first, db.write(cmd))
        self.assertEqual(UUID(first["id"]).version, 7)
        copy = db.write(self.command("copy", first))
        self.assertNotEqual(first["id"], copy["id"])
        second = db.write(self.command("update", first, name="New"))
        archived = db.write(self.command("archive", second))
        db.write(self.command("restore", archived))
        self.assertEqual(len(db.read(signed(self.owner, "plan_history", id=first["id"]))["items"]), 4)
        self.assertEqual(
            db.read(signed(self.owner, "plan_open", id=first["id"], revision=1, historical=True)), first
        )
        with self.assertRaises(ValueError):
            db.write(self.command("update", first))

    def test_race(self):
        db.migrate()
        item = db.write(self.command())

        def attempt(_):
            try:
                db.write(self.command("update", item))
                return 1
            except ValueError:
                return 0

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(pool.map(attempt, range(2))), 1)

    def test_security(self):
        db.migrate()
        with self.assertRaises(ValueError):
            db.read(signed("authenticated:other", "plan_list"))
        for change in (dict(confirmed=False), dict(summary={})):
            with self.assertRaises(ValueError):
                db.write(self.command(**change))
        contexts.write(fixture.PlanningStore.form(self, "update", self.item))
        with self.assertRaises(ValueError):
            db.write(self.command())

    def test_invalid_schema(self):
        write_deltalake(str(self.root / db.TABLE), pa.table({"other": [1]}))
        with self.assertRaises(ValueError):
            db.migrate()

    def test_backup_lock(self):
        from delta_backups import Archives, BackupError

        (self.root / "backup").mkdir()
        archive = Archives(self.root / "backup", dict(financial=self.root, mcp=self.root))
        with db.lock(), self.assertRaises(BackupError), archive.locked():
            self.fail("Concurrent backup")

    def test_preserve_snapshots(self):
        db.migrate()
        item = db.write(self.command())
        self.plan.targets[0].goal.name = "Different"
        with self.assertRaises(ValueError):
            db.write(self.command("update", item))
        self.context.capacity.surplus = "0"
        contexts.write(fixture.PlanningStore.form(self, "update", self.item))
        saved = db.read(signed(self.owner, "plan_open", id=item["id"], revision=1, historical=True))
        self.assertEqual(saved, item)
        self.assertEqual(saved["plan"]["context"]["capacity"]["surplus"], "300")
