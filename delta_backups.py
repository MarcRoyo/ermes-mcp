"""Portable local Delta archives. Only the authenticated workspace bridge calls this module."""
import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import stat
import tempfile
import threading
import time
import zipfile
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from fcntl import flock, LOCK_EX, LOCK_NB, LOCK_SH
from functools import wraps
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from deltalake import DeltaTable
from starlette.responses import JSONResponse

NAME = re.compile(r"[\w][\w .-]{0,99}")
PACKAGE = re.compile(r"ermes-\d{8}T\d{6}Z-[0-9a-f]{12}\.zip")
LOCKS = ("institutions", "patrimony", "bank_accounts", "journal_entries", "categories",
         "category_rules", "budgets", "financial_goals", "financial_projection_configurations", "financial_planning_contexts", "financial_plans", "financial_plan_baselines", "financial_observations")
MAX_FILES = 200000
MAX_MANIFEST = 32 * 1024 * 1024
MCP_ROOT = Path("delta_data")


def require(ok, message="Paquete incompleto o no válido."):
    if not ok:
        raise BackupError(message)


class BackupError(Exception):
    pass


def protected_write(fn):
    @wraps(fn)
    def write(*args, **kwargs):
        with (MCP_ROOT / ".backup.lock").open("a") as lock:
            flock(lock, LOCK_SH)
            return fn(*args, **kwargs)
    return write


def transfer(source, destination=None):
    digest = hashlib.sha256()
    while block := source.read(1024 * 1024):
        digest.update(block)
        if destination is not None:
            destination.write(block)
    return digest.hexdigest()


def inventory(roots):
    tables = {}
    for area, root in roots.items():
        for path in sorted(root.iterdir()):
            if path.name.startswith(".") or not (path / "_delta_log").is_dir():
                continue
            require(NAME.fullmatch(path.name) and not path.is_symlink() and not (path / "_delta_log").is_symlink())
            tables[f"{area}/{path.name}"] = DeltaTable(str(path)).version()
    return tables


def validate_table(path, version):
    table = DeltaTable(str(path))
    require(table.version() == version)
    for uri in table.file_uris():
        parts = urlsplit(uri)
        file = Path(unquote(parts.path)).resolve()
        require(parts.scheme in ("", "file") and not parts.netloc and file.is_relative_to(path.resolve())
                and file.is_file())


class Archives:
    def __init__(self, base, roots):
        self.base = base.resolve(strict=True)
        self.roots = roots
        self.pending = {}
        self.guard = threading.Lock()

    def folder(self, name):
        if not name:
            return self.base
        require(isinstance(name, str) and NAME.fullmatch(name) and name == name.strip(), "Carpeta no válida.")
        path = self.base / name
        require(not path.is_symlink() and (not path.exists() or path.is_dir()), "Carpeta no válida.")
        return path

    @contextmanager
    def locked(self):
        with ExitStack() as stack:
            locks = [self.roots["mcp"] / ".backup.lock"]
            locks.extend(self.roots["financial"] / f".{name}.lock" for name in LOCKS)
            for path in locks:
                handle = stack.enter_context(path.open("a"))
                try:
                    flock(handle, LOCK_EX | LOCK_NB)
                except BlockingIOError:
                    raise BackupError("Hay otra escritura en curso. Vuelve a intentarlo.") from None
            yield

    def create(self, folder, tables):
        folder.mkdir(mode=0o700, exist_ok=True)
        now = datetime.now(timezone.utc)
        name = f"ermes-{now:%Y%m%dT%H%M%SZ}-{uuid4().hex[:12]}.zip"
        manifest = dict(format="ermes.delta.v1", created_at=now.isoformat(), tables=tables, files={})
        with tempfile.TemporaryDirectory(dir=folder, prefix=".export-") as work:
            temp = Path(work) / name
            self.write_package(temp, manifest, tables)
            require(inventory(self.roots) == tables, "Los datos han cambiado. Repite la copia.")
            require(not (folder / name).exists())
            temp.rename(folder / name)
        return name

    def write_package(self, target, manifest, tables):
        with target.open("xb") as temp:
            os.chmod(target, 0o600)
            with zipfile.ZipFile(temp, "w", allowZip64=True) as archive:
                for key, version in tables.items():
                    area, table = key.split("/")
                    path = self.roots[area] / table
                    validate_table(path, version)
                    for file in sorted(path.rglob("*")):
                        require(not file.is_symlink())
                        if file.is_dir():
                            continue
                        require(file.is_file() and len(manifest["files"]) < MAX_FILES)
                        member = f"{key}/{file.relative_to(path).as_posix()}"
                        require("\\" not in member)
                        with file.open("rb") as src, archive.open(member, "w", force_zip64=True) as dst:
                            manifest["files"][member] = transfer(src, dst)
                encoded = json.dumps(manifest, sort_keys=True).encode()
                require(len(encoded) <= MAX_MANIFEST)
                archive.writestr("manifest.json", encoded)
            temp.flush()
            os.fsync(temp.fileno())

    def manifest(self, archive):
        entries = archive.infolist()
        require(1 < len(entries) <= MAX_FILES + 1 and len(set(archive.namelist())) == len(entries))
        require(all(i.compress_type == zipfile.ZIP_STORED and i.compress_size == i.file_size
                    and not stat.S_ISLNK(i.external_attr >> 16) for i in entries))
        require(archive.getinfo("manifest.json").file_size <= MAX_MANIFEST)
        data = json.loads(archive.read("manifest.json"))
        require(data["format"] == "ermes.delta.v1" and data["tables"] and
                set(data["files"]) | {"manifest.json"} == set(archive.namelist()))
        for key, version in data["tables"].items():
            area, name = key.split("/")
            require(area in self.roots and NAME.fullmatch(name) and type(version) is int and version >= 0)
        for member in data["files"]:
            parts = member.split("/")
            require(len(parts) >= 3 and "/".join(parts[:2]) in data["tables"] and "\\" not in member
                    and all(p not in ("", ".", "..") for p in parts))
        return data

    def restore(self, archive, data, current):
        # Stage on each target filesystem, verify everything before moving any live table.
        required = {}
        for member in data["files"]:
            root = self.roots[member.split("/", 1)[0]]
            device = root.stat().st_dev
            required[device] = required.get(device, 0) + archive.getinfo(member).file_size + 4096
            require(required[device] < shutil.disk_usage(root).free, "Espacio insuficiente para restaurar.")
        with ExitStack() as stack:
            stage = {area: Path(stack.enter_context(tempfile.TemporaryDirectory(dir=root, prefix=".stage-")))
                     for area, root in self.roots.items()}
            for member, checksum in data["files"].items():
                area, relative = member.split("/", 1)
                target = stage[area] / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(member) as src, target.open("xb") as dst:
                    require(transfer(src, dst) == checksum, "Fallo de integridad. No se ha restaurado la copia.")
            for key, version in data["tables"].items():
                area, name = key.split("/")
                validate_table(stage[area] / name, version)
            require(inventory(self.roots) == current, "Los datos han cambiado. Revisa la restauración.")
            recovery = ".before-restore-" + uuid4().hex
            moved = []
            try:
                for key in sorted(current.keys() | data["tables"].keys()):
                    area, name = key.split("/")
                    root = self.roots[area]
                    live = root / name
                    if key in current:
                        old = root / recovery / name
                        old.parent.mkdir(mode=0o700, exist_ok=True)
                        live.rename(old)
                        moved.append((old, live))
                    else:
                        require(not live.exists() and not live.is_symlink())
                    if key in data["tables"]:
                        new = stage[area] / name
                        new.rename(live)
                        moved.append((live, new))
            except BaseException:
                for source, destination in reversed(moved):
                    source.rename(destination)
                raise
            return recovery

    def run(self, scope, action, folder="", package="", token=""):
        require(isinstance(scope, str) and scope, "Sesión no válida.")
        require(self.guard.acquire(False), "Otra operación está en curso.")
        try:
            now = time.monotonic()
            self.pending = {k: v for k, v in self.pending.items() if v[0] > now}
            if action == "list":
                path = self.folder(folder)
                folders = sorted(p.name for p in self.base.iterdir()
                                 if NAME.fullmatch(p.name) and p.name == p.name.strip() and not p.is_symlink() and p.is_dir())
                locations = [path] if folder else [path, *(self.folder(name) for name in folders)]
                packages = [dict(name=p.name, folder="" if location == self.base else location.name,
                                 bytes=p.stat().st_size, modified=p.stat().st_mtime)
                            for location in locations for p in location.glob("ermes-*.zip")
                            if PACKAGE.fullmatch(p.name) and not p.is_symlink() and p.is_file()]
                packages.sort(key=lambda item: item["modified"], reverse=True)
                return dict(folders=folders, packages=packages)
            with self.locked(), ExitStack() as stack:
                current = inventory(self.roots)
                commit = action == "confirm"
                if commit:
                    request = self.pending.pop(scope, None)
                    require(request and secrets.compare_digest(request[1], token), "Confirmación caducada o no válida.")
                    _, _, action, folder, package, expected, versions = request
                    require(versions == current, "Los datos han cambiado. Vuelve a revisar la operación.")
                require(action in ("create", "restore"))
                path = self.folder(folder)
                digest = None
                if action == "restore":
                    require(PACKAGE.fullmatch(package) and not (path / package).is_symlink())
                    src = stack.enter_context((path / package).open("rb"))
                    digest = transfer(src)
                    if commit:
                        require(digest == expected, "El paquete ha cambiado.")
                    archive = stack.enter_context(zipfile.ZipFile(src))
                    data = self.manifest(archive)
                    tables = data["tables"]
                    if commit:
                        recovery = self.restore(archive, data, current)
                        return dict(done="restore", package=package, count=len(tables), recovery=recovery)
                else:
                    tables = current
                    require(tables, "No hay tablas Delta disponibles.")
                    if commit:
                        return dict(done="create", package=self.create(path, current), count=len(tables))
                require(len(self.pending) < 128, "Demasiadas solicitudes pendientes.")
                challenge = secrets.token_urlsafe(24)
                self.pending[scope] = (time.monotonic() + 120, challenge, action, folder, package, digest, current)
                return dict(token=challenge, action=action, folder=folder, package=package,
                            tables=sorted(tables), removed=sorted(current.keys() - tables.keys()))
        finally:
            self.guard.release()


def register_backups(mcp):
    secret = os.getenv("ERMES_BACKUP_TOKEN_FILE")
    if not secret:
        return
    token = Path(secret).read_text().strip()
    require(len(token) >= 32)
    store = Archives(Path(os.environ["ERMES_BACKUP_ROOT"]),
                     {"financial": Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"]), "mcp": MCP_ROOT})

    @mcp.custom_route("/internal/delta-backups", methods=["POST"])
    async def backups(request):
        if not secrets.compare_digest(request.headers.get("authorization", ""), "Bearer " + token):
            return JSONResponse({"error": "Acceso denegado."}, status_code=403)
        try:
            payload = await request.json()
            return JSONResponse(await asyncio.to_thread(store.run, **payload))
        except BackupError as exc:
            return JSONResponse({"error": str(exc)})
        except Exception:
            logging.exception("Delta backup operation failed")
            return JSONResponse({"error": "No se pudo completar la operación. Comprueba el paquete y el disco."})
