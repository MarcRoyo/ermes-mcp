from datetime import datetime, timezone
from unittest.mock import patch
from unittest import TestCase
from uuid import uuid4, UUID
from concurrent.futures import ThreadPoolExecutor
import pyarrow as pa
from deltalake import write_deltalake
from simulation_contract import signed
import test_plan_store as fixture
import baseline_store as db


class Baselines(TestCase):
    command = fixture.Plans.command

    def setUp(self):
        fixture.Plans.setUp(self)
        self.item_context = self.item
        db.plans.migrate()
        self.item = db.plans.write(self.command())
        clock = patch.object(db, "now", return_value=datetime(2026, 1, 1, 12, tzinfo=timezone.utc))
        clock.start()
        self.addCleanup(clock.stop)
        db.migrate()
        db.migrate()

    def read(self, op="active", **kw):
        return db.read(signed(self.owner, "baseline_" + op, **kw))

    def offer(self, **changes):
        token = self.item["id"] + "@" + str(self.item["revision"])
        r = self.read("review", plan=token)
        data = dict(
            active=r["active"],
            sequence=r["sequence"],
            content=r["content"],
            plan=token,
            warnings=sorted(r["data"]["warnings"]),
            consent=db.policy.VERSION,
            confirmed=True,
            request=str(uuid4()),
            execution=str(uuid4()),
        )
        return signed(self.owner, "replace" if r["active"] else "approve", **{**data, **changes})

    def test_chain(self):
        self.assertIsNone(self.read()["active"])
        for _ in range(6):
            self.item = db.plans.write(self.command("update", self.item))
        offer = self.offer()
        a = db.write(offer)
        self.assertEqual(a, db.write(offer))
        self.assertEqual(UUID(a["id"]).version, 7)
        frozen = self.read()
        self.assertTrue(frozen["meta"]["plan"].endswith("@7"))
        self.assertIn("manual_unverified", frozen["meta"]["evidence"]["warnings"])
        self.assertTrue(self.read("verify", id=a["id"])["matches"])
        stale = self.offer()
        self.plan.pools[0].opening = "200"
        self.item = db.plans.write(self.command("update", self.item))
        with self.assertRaises(ValueError):
            db.write(stale)
        self.assertEqual(self.read()["latest"], 8)
        self.assertEqual(self.read(), dict(frozen, latest=8))
        b = db.write(self.offer())
        self.assertEqual(self.read()["active"], b["id"])
        with (
            patch.object(db.policy, "project", side_effect=AssertionError),
            patch.object(db.policy, "ENGINE", "new"),
        ):
            old = self.read("open", id=a["id"])
            self.assertFalse(old["data"]["compatible"])
            self.assertEqual(old["meta"]["status"], "superseded")
            self.assertEqual(old["data"]["summary"], frozen["data"]["summary"])
            self.assertEqual(len(self.read("periods", id=a["id"], offset=0)["periods"]), 12)
        db.write(
            signed(
                self.owner,
                "terminate",
                active=b["id"],
                sequence=2,
                confirmed=True,
                execution="fixture",
                request=str(uuid4()),
                content=self.read()["meta"]["content"],
            )
        )
        self.assertIsNone(self.read()["active"])
        self.assertEqual(self.read("list")["items"][0]["status"], "terminated")
        self.assertNotEqual(db.write(self.offer())["id"], b["id"])

    def test_races(self):
        def attempt(env):
            try:
                return db.write(env)
            except ValueError:
                return None

        for seq in (1, 2):
            with ThreadPoolExecutor(2) as pool:
                self.assertEqual(sum(bool(x) for x in pool.map(attempt, [self.offer(), self.offer()])), 1)
            self.assertEqual(self.read()["sequence"], seq)

    def test_denied(self):
        with self.assertRaises(ValueError):
            db.read(signed("authenticated:other", "baseline_list"))
        for changes in (dict(confirmed=False), dict(content="bad"), dict(warnings=[])):
            with self.assertRaises(ValueError):
                db.write(self.offer(**changes))
        offer = self.offer()
        db.plans.contexts.write(fixture.fixture.PlanningStore.form(self, "update", self.item_context))
        with self.assertRaises(ValueError):
            db.write(offer)
        self.assertIsNone(self.read()["active"])

    def test_atomic_failure(self):
        cmd = self.offer()
        with patch.object(db, "write_deltalake", side_effect=OSError), self.assertRaises(OSError):
            db.write(cmd)
        self.assertIsNone(self.read()["active"])
        db.write(cmd)
        with patch.object(db, "TABLE", "bad"):
            write_deltalake(str(self.root / "bad"), pa.table({"x": [1]}))
            with self.assertRaises(ValueError):
                db.migrate()

    def maximum(self):
        from financial_goals import save_goal, rows
        from financial_ids import uuid7
        from coordinated import Flow

        p = self.plan
        p.months = 600
        for i in range(4):
            uid = uuid7(datetime.now(timezone.utc))
            save_goal(self.root, dict(name="Goal " + str(i), target_value="500", target_currency="EUR"), uid)
            current = next(g for g in rows(self.root, "financial_goals") if g["financial_goal_id"] == uid)
            t = p.targets[0].model_copy(deep=True)
            t.goal.financial_goal_id = uid
            t.goal.name = current["name"]
            t.goal.updated_at = current["updated_at"].isoformat()
            p.targets.append(t)
        for t in p.targets:
            t.deadline = "2076-01-31"
        p.pools = [
            p.pools[0].model_copy(
                update=dict(
                    opening="10", key=str(i), goal=p.targets[i % 5].goal.financial_goal_id, rate=str(i)
                )
            )
            for i in range(12)
        ]
        p.flows = [
            Flow(key=str(i), kind="withdrawal", source=str(i % 12), amount="1", day=str(2027 + i) + "-01-31")
            for i in range(32)
        ]
        self.item = db.plans.write(self.command("update", self.item))

    def test_maximum(self):
        self.maximum()
        r = db.write(self.offer())
        self.assertEqual(len(self.read()["data"]["chart"]), 602)
        self.assertEqual(len(self.read("periods", id=r["id"], offset=601)["periods"][0]["details"]), 12)

    def test_restore(self):
        from delta_backups import Archives
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import os

        first = db.write(self.offer())
        with TemporaryDirectory() as folder:
            temp = Path(folder)
            for name in ("source", "target", "other", "archive"):
                (temp / name).mkdir()

            def run(fin, mcp, action, **kw):
                archive = Archives(temp / "archive", dict(financial=fin, mcp=mcp))
                preview = archive.run("test", action, **kw)
                return archive.run("test", "confirm", token=preview["token"])

            package = run(self.root, temp / "source", "create", folder="")["package"]
            run(temp / "target", temp / "other", "restore", folder="", package=package)
            with patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=str(temp / "target")):
                self.assertEqual(self.read()["active"], first["id"])

    def test_changed_goal(self):
        db.write(self.offer())
        approved = self.read()["data"]
        goal = db.DeltaTable(str(self.root / "financial_goals"))
        goal.update(updates={"name": "'Revised'"})
        self.assertTrue(self.read("changes", id=self.read()["active"])["changes"])
        self.assertEqual(self.read()["data"], approved)
        with self.assertRaises(ValueError):
            db.write(self.offer())
