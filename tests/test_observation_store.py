import unittest
from unittest.mock import patch
from datetime import datetime, timezone
from simulation_contract import signed
import test_baseline_store as fixture
import observation_store as db


class Records(unittest.TestCase):
    def setUp(self):
        x = fixture.Baselines()
        self.x = x
        self.addCleanup(x.doCleanups)
        x.setUp()
        self.item = db.base.write(x.offer())
        db.migrate()
        db.migrate()
        clock = patch.object(db.base, "now", return_value=datetime(2026, 3, 1, tzinfo=timezone.utc))
        clock.start()
        self.addCleanup(clock.stop)

    def form(self, op="monitor", **kw):
        return signed(self.x.owner, op, day="2026-01-31", mode="effective", **kw)

    def test_scope(self):
        with self.assertRaises(ValueError):
            db.read(signed("authenticated:other", "monitor"))
        self.assertEqual(db.read(self.form())["token"], db.read(self.form())["token"])

    def command(self, result, op="manual", **values):
        from uuid import uuid4

        return self.form(
            op,
            token=result["token"],
            revision=result["revision"],
            values=values,
            confirmed=True,
            execution="fixture",
            request=str(uuid4()),
        )

    def test_revision(self):
        r = db.read(self.form())
        key = next(iter(r["report"]["state"]["resources"]))
        cmd = self.command(r, resource=key, amount="110")
        first = db.write(cmd)
        self.assertEqual(first["revision"], 1)
        self.assertEqual(db.write(cmd)["id"], first["id"])
        with self.assertRaises(ValueError):
            db.write(self.command(r, resource=key, amount="150"))
        second = db.write(self.command(first, "portion", resource=key, amount="100"))
        with self.assertRaises(ValueError):
            db.write(self.command(second, "allocate", pool="A", amount="101"))
        third = db.write(self.command(second, "allocate", pool="A", amount="100"))
        self.assertTrue(third["report"]["series"])
        self.assertEqual(len(db.read(self.form("monitor_history"))["items"]), 3)
        old = db.read(self.form("monitor_open", id=first["id"]))
        self.assertEqual(old["report"], first["report"])
        self.assertEqual(self.x.read()["active"], self.item["id"])

    def test_pool_does_not_change_flow_coverage(self):
        data=dict(choices=dict(complete=True,pools={}),evidence=dict(flows={}))
        db.change(data,"allocate",dict(pool="A",amount="10"))
        self.assertTrue(data["choices"]["complete"])

    def test_source_revision(self):
        initial = db.read(self.form())
        saved = db.write(self.command(initial, "save_report"))
        original = db.sources

        def corrected(*args):
            data = original(*args)
            data["versions"]["journal_entries"] = 99
            return data

        with patch.object(db, "sources", corrected):
            self.assertTrue(db.read(self.form())["reset"])
            with self.assertRaisesRegex(ValueError, "Stale evidence"):
                db.write(self.command(saved, "save_report"))
            self.assertEqual(db.read(self.form("monitor_open", id=saved["id"]))["report"], saved["report"])

    def test_concurrent(self):
        from concurrent.futures import ThreadPoolExecutor

        initial = db.read(self.form())
        commands = [self.command(initial, "save_report") for _ in range(2)]
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(db.write, cmd) for cmd in commands]
        self.assertEqual(sum(j.exception() is None for j in jobs), 1)
        self.assertIn("Stale evidence", [str(j.exception()) for j in jobs])
        self.assertEqual(len(db.load_rows(self.x.owner)), 1)

    def test_restore(self):
        from delta_backups import Archives
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import os

        first = db.write(self.command(db.read(self.form()), "save_report"))
        with TemporaryDirectory() as folder:
            temp = Path(folder)
            for name in ("source", "target", "other", "archive"):
                (temp / name).mkdir()

            def run(fin, mcp, action, **kw):
                archive = Archives(temp / "archive", dict(financial=fin, mcp=mcp))
                preview = archive.run("test", action, **kw)
                return archive.run("test", "confirm", token=preview["token"])

            package = run(self.x.root, temp / "source", "create", folder="")["package"]
            run(temp / "target", temp / "other", "restore", folder="", package=package)
            with patch.dict(os.environ, ERMES_FINANCIAL_DATA_ROOT=str(temp / "target")):
                self.assertEqual(db.read(self.form("monitor_open", id=first["id"]))["id"], first["id"])
