import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from delta_backups import Archives, BackupError


class BackupTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.base = root / "backups"
        self.base.mkdir()
        self.roots = {area: root / area for area in ("financial", "mcp")}
        self.store = Archives(self.base, self.roots)
        self.journal = self.roots["financial"] / "journal_entries"
        self.chat = self.roots["mcp"] / "chat_conversation_data"
        for path in (self.journal, self.chat):
            write_deltalake(str(path), pa.table({"value": [1]}))
        write_deltalake(str(self.journal), pa.table({"value": [2]}), mode="append")

    def create(self):
        preview = self.store.run("a", "create", folder="Exports")
        self.assertFalse((self.base / "Exports").exists())
        with self.assertRaises(BackupError):
            self.store.run("b", "confirm", token=preview["token"])
        done = self.store.run("a", "confirm", token=preview["token"])
        with self.assertRaises(BackupError):
            self.store.run("a", "confirm", token=preview["token"])
        return done["package"]

    def test_roundtrip(self):
        name = self.create()
        listing = self.store.run("a", "list", folder="Exports")
        self.assertEqual(listing["packages"][0]["name"], name)
        with ZipFile(self.base / "Exports" / name) as archive:
            self.assertIn("manifest.json", archive.namelist())
            self.assertTrue(any("journal_entries/_delta_log" in k for k in archive.namelist()))
        write_deltalake(str(self.journal), pa.table({"value": [3]}), mode="append")
        extra = self.roots["mcp"] / "added_later"
        write_deltalake(str(extra), pa.table({"value": [4]}))
        preview = self.store.run("a", "restore", "Exports", name)
        self.assertEqual(preview["removed"], ["mcp/added_later"])
        self.assertEqual(DeltaTable(str(self.journal)).version(), 2)
        done = self.store.run("a", "confirm", token=preview["token"])
        self.assertFalse(extra.exists())
        self.assertEqual(DeltaTable(str(self.journal)).version(), 1)
        self.assertEqual(DeltaTable(str(self.journal), version=0).to_pyarrow_table().num_rows, 1)
        self.assertEqual(DeltaTable(str(self.chat)).to_pyarrow_table().num_rows, 1)
        self.assertEqual(DeltaTable(str(self.journal.parent / done["recovery"] / self.journal.name)).version(), 2)

    def test_tampering_and_path_rejection(self):
        for folder in ("..", "../outside", "/tmp", ".hidden", "a/b"):
            with self.assertRaises(BackupError):
                self.store.run("a", "create", folder)
        (self.base / "link").symlink_to(self.journal)
        with self.assertRaises(BackupError):
            self.store.run("a", "list", "link")
        name = self.create()
        preview = self.store.run("a", "restore", "Exports", name)
        with ZipFile(self.base / "Exports" / name, "a") as archive:
            archive.writestr("../bad", "bad")
        with self.assertRaises(BackupError):
            self.store.run("a", "confirm", token=preview["token"])
        with self.assertRaises(BackupError):
            self.store.run("a", "restore", "Exports", name)
        self.assertEqual(DeltaTable(str(self.journal)).version(), 1)

    def test_rollback_and_expiry(self):
        name = self.create()
        write_deltalake(str(self.journal), pa.table({"value": [3]}), mode="append")
        preview = self.store.run("a", "restore", "Exports", name)
        with patch("delta_backups.time.monotonic", return_value=float("inf")), self.assertRaises(BackupError):
            self.store.run("a", "confirm", token=preview["token"])
        preview = self.store.run("a", "restore", "Exports", name)
        rename = Path.rename
        def fail_second(path, dest):
            if path.name == self.chat.name and path.parent.name.startswith(".stage-"):
                raise OSError("simulated failure")
            return rename(path, dest)
        with patch.object(Path, "rename", fail_second), self.assertRaises(OSError):
            self.store.run("a", "confirm", token=preview["token"])
        self.assertEqual(DeltaTable(str(self.journal)).version(), 2)
        self.assertEqual(DeltaTable(str(self.chat)).version(), 0)

    def test_internal_route_requires_dedicated_token(self):
        from fastmcp import FastMCP
        from starlette.testclient import TestClient
        from delta_backups import register_backups
        import os
        token = self.base / "secret"
        token.write_text("s" * 48)
        mcp = FastMCP("test")
        with patch.dict(os.environ, ERMES_BACKUP_TOKEN_FILE=str(token), ERMES_BACKUP_ROOT=str(self.base),
                        ERMES_FINANCIAL_DATA_ROOT=str(self.roots["financial"])):
            register_backups(mcp)
        with TestClient(mcp.http_app()) as client:
            url = "/internal/delta-backups"
            data = {"action": "list", "scope": "test"}
            self.assertEqual(client.post(url, json=data).status_code, 403)
            response = client.post(url, json=data, headers={"Authorization": "Bearer " + token.read_text()})
            self.assertEqual(response.json()["packages"], [])

    def test_portable_package_restores_to_empty_roots(self):
        name = self.create()
        item, = self.store.run("b", "list")["packages"]
        self.assertEqual((item["folder"], item["name"]), ("Exports", name))
        roots = {area: self.base.parent / ("new-" + area) for area in self.roots}
        for path in roots.values():
            path.mkdir()
        target = Archives(self.base, roots)
        preview = target.run("b", "restore", "Exports", name)
        target.run("b", "confirm", token=preview["token"])
        self.assertEqual(DeltaTable(str(roots["financial"] / "journal_entries")).version(), 1)
        self.assertEqual(DeltaTable(str(roots["mcp"] / self.chat.name)).version(), 0)

    def test_checksum_failure_and_changed_live_version_are_rejected(self):
        name = self.create()
        package = self.base / "Exports" / name
        preview = self.store.run("a", "restore", "Exports", name)
        write_deltalake(str(self.chat), pa.table({"value": [2]}), mode="append")
        with self.assertRaises(BackupError):
            self.store.run("a", "confirm", token=preview["token"])
        with ZipFile(package) as archive:
            files = {member: archive.read(member) for member in archive.namelist()}
        member = next(k for k in files if k.endswith(".parquet"))
        files[member] += b"broken"
        with ZipFile(package, "w") as archive:
            for path, content in files.items():
                archive.writestr(path, content)
        preview = self.store.run("a", "restore", "Exports", name)
        with self.assertRaisesRegex(BackupError, "integridad"):
            self.store.run("a", "confirm", token=preview["token"])
        self.assertEqual(DeltaTable(str(self.chat)).version(), 1)
