import os
import asyncio
import base64
import json
import logging
import random
import sys
import threading

from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError, TableNotFoundError
from sqlglot.errors import SqlglotError

from uuid import UUID

from delta_backups import protected_write, register_backups
from domain_registry import load_domains
from intent_classifier import classify, load_config, search
from financial_datasets import DatasetRegistry, SelectionUpdateError
from financial_records import (
    edit_bank_record, edit_managed_records, find_bank_records, find_institutions as lookup_institutions,
    find_managed_records, write_institution,
    save_financial_record, validate_financial_record,
)
from write_tracing import trace_write

from fastmcp import FastMCP, Context
from fastmcp.exceptions import ToolError
from fastmcp.tools.tool import ToolResult

from mcp.types import TextContent

from urllib.request import urlopen
from http.client import HTTPException
from pymilvus import DataType, MilvusClient
from pymilvus.exceptions import MilvusException


# =============================================================================
# Configuration
# =============================================================================

MILVUS_URI = "http://milvus-standalone:19530"

INTENTS_COLLECTION = "intents"
INTENTS_DATA_DIR = Path(__file__).resolve().parent / "intent_data"

DEFAULT_SUBJECT = "unknown"

CHAT_CONVERSATION_PATH = "./delta_data/chat_conversation_data"
WEB_SCRAPING_PATH = "./delta_data/web_scraping_data"


UTC_TIMESTAMP = pa.timestamp(
    "us",
    tz="UTC",
)


CHAT_CONVERSATION_SCHEMA = pa.schema(
    [
        pa.field(
            "capture_time",
            UTC_TIMESTAMP,
        ),
        pa.field(
            "session_id",
            pa.string(),
        ),
        pa.field(
            "user_id",
            pa.string(),
        ),
        pa.field(
            "who_talks",
            pa.string(),
        ),
        pa.field(
            "message",
            pa.string(),
        ),
    ]
)


WEB_SCRAPING_SCHEMA = pa.schema(
    [
        pa.field(
            "capture_time",
            UTC_TIMESTAMP,
        ),
        pa.field(
            "data_type",
            pa.string(),
        ),
        pa.field(
            "data_key",
            pa.string(),
        ),
        pa.field(
            "data_value",
            pa.string(),
        ),
    ]
)


# =============================================================================
# Logging
# =============================================================================

logger = logging.getLogger(
    "ermes.mcp"
)

logger.setLevel(
    logging.DEBUG
)

logger.propagate = False


if not logger.handlers:
    handler = logging.StreamHandler(
        sys.stdout
    )

    handler.setFormatter(
        logging.Formatter(
            "[%(asctime)s] "
            "thread=%(thread)s:"
            "%(levelname)s: "
            "%(message)s"
        )
    )

    logger.addHandler(
        handler
    )


# =============================================================================
# MCP
# =============================================================================

mcp = FastMCP(
    name="Dice Roller"
)


register_backups(mcp)


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def monitoring_records(envelope: dict) -> dict:
    """Read an authenticated monitoring report."""
    from observation_store import read
    try:
        return await asyncio.to_thread(read, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa la font i la versió del seguiment.") from None


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def commit_monitoring(envelope: dict) -> dict:
    """Append an explicitly confirmed observation revision."""
    from observation_store import write
    try:
        return await trace_write(write, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa els límits i les versions. Torna a obrir la revisió.") from None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def baseline_records(envelope: dict) -> dict:
    """Read an authenticated baseline or approval review."""
    from baseline_store import read
    try:
        return await asyncio.to_thread(read, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa la font i la versió de la base.") from None


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def commit_baseline(envelope: dict) -> dict:
    """Append an explicitly confirmed baseline transition."""
    from baseline_store import write
    try:
        return await trace_write(write, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa els límits i les versions. Torna a obrir la revisió.") from None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def plan_records(envelope: dict) -> dict:
    """Read an authenticated catalogue, reference or plan."""
    from plan_store import read
    try:
        return await asyncio.to_thread(read, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa la font i la versió del pla.") from None


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def commit_plan(envelope: dict) -> dict:
    """Append an explicitly confirmed plan revision."""
    from plan_store import write
    try:
        return await trace_write(write, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa els límits i les versions. Torna a obrir el context.") from None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def planning_records(envelope: dict) -> dict:
    """Read an authenticated catalogue, reference or planning context."""
    from planning_store import read
    try:
        return await asyncio.to_thread(read, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa la font i la versió del context.") from None


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def commit_planning_context(envelope: dict) -> dict:
    """Append an explicitly confirmed planning context revision."""
    from planning_store import write
    try:
        return await trace_write(write, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa els límits i les versions. Torna a obrir el context.") from None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def simulation_references(envelope: dict) -> dict:
    """Return one signed, scoped financial observation."""
    from simulation_store import reference
    try:
        return await asyncio.to_thread(reference, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("No s'ha pogut verificar la font financera.") from None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def simulation_records(envelope: dict) -> dict:
    """Read authorized, signed simulation selections."""
    from simulation_store import read
    try:
        return await asyncio.to_thread(read, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("No s’han pogut obtenir les simulacions.") from None


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def commit_simulation(envelope: dict) -> dict:
    """Commit one confirmed, signed simulation revision."""
    from simulation_store import write
    try:
        return await trace_write(write, envelope)
    except (ValueError, KeyError, TypeError, OSError, DeltaError, ArithmeticError):
        raise ToolError("Revisa la versió i l’objectiu. Torna a obrir la simulació.") from None


datasets = DatasetRegistry()
data_selections = DatasetRegistry(track_journal_rows=True)


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def check_financial_record(kind: str, fields: dict) -> dict:
    """Check a draft against all affected JSON schemas and Delta relations without saving it."""
    try:
        return await asyncio.to_thread(validate_financial_record, kind, fields)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not validate financial record")
        raise ToolError("No s'han pogut validar les dades financeres.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def create_financial_record(kind: str, fields: dict) -> dict:
    """Save confirmed bank, investment, asset, or liability data in Delta."""
    try:
        return await trace_write(save_financial_record, kind, fields)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not save financial record")
        raise ToolError("No s'han pogut desar les dades financeres.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def find_managed_investment_accounts(targets: list[str], brokerage: bool = False) -> dict:
    """Resolve managed or brokerage accounts by exact asset ID, alias, description or account code."""
    try:
        return await asyncio.to_thread(find_managed_records, targets, brokerage)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not find managed accounts")
        raise ToolError("No s'han pogut consultar les carteres.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def check_managed_investment_update(versions: dict[str, str], changes: dict, brokerage: bool = False) -> dict:
    """Validate an update against the selected account snapshots without saving."""
    try:
        return await asyncio.to_thread(edit_managed_records, versions, changes, brokerage=brokerage)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not validate managed account update")
        raise ToolError("No s'han pogut validar els canvis.") from exc


@mcp.tool(annotations={"destructiveHint": True, "openWorldHint": False})
async def update_managed_investment_accounts(versions: dict[str, str], changes: dict, brokerage: bool = False) -> dict:
    """Save confirmed field updates across the linked investment tables."""
    try:
        return await trace_write(edit_managed_records, versions, changes, brokerage=brokerage, save=True)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not save managed account update")
        raise ToolError("No s'han pogut desar els canvis.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def find_bank_accounts(targets: list[str]) -> dict:
    """Resolve an existing bank account by ID, IBAN, alias or account holder."""
    try:
        return await asyncio.to_thread(find_bank_records, targets)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Bank account operation failed: find_bank_accounts")
        raise ToolError("No s’ha pogut completar l’operació del compte bancari.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def check_bank_account_update(versions: dict[str, str], changes: dict) -> dict:
    """Validate proposed bank account changes without saving."""
    try:
        return await asyncio.to_thread(edit_bank_record, versions, changes)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Bank account operation failed: check_bank_account_update")
        raise ToolError("No s’ha pogut completar l’operació del compte bancari.") from exc


@mcp.tool(annotations={"destructiveHint": True, "openWorldHint": False})
async def update_bank_account(versions: dict[str, str], changes: dict) -> dict:
    """Save confirmed bank account changes."""
    try:
        return await trace_write(edit_bank_record, versions, changes, save=True)
    except (ValueError, ArithmeticError) as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Bank account operation failed: update_bank_account")
        raise ToolError("No s’ha pogut completar l’operació del compte bancari.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def find_institutions(targets: list[str]) -> dict:
    """Resolve an institution by ID or exact name."""
    try:
        return await asyncio.to_thread(lookup_institutions, targets)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Institution operation failed: find_institutions")
        raise ToolError("No s’ha pogut completar l’operació de la institució.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def check_institution_update(versions: dict[str, str], changes: dict) -> dict:
    """Validate an institution draft."""
    try:
        return await asyncio.to_thread(write_institution, changes, save=False, versions=versions)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Institution operation failed: check_institution_update")
        raise ToolError("No s’ha pogut completar l’operació de la institució.") from exc


@mcp.tool(annotations={"destructiveHint": True, "openWorldHint": False})
async def update_institution(versions: dict[str, str], changes: dict) -> dict:
    """Save confirmed institution name changes."""
    try:
        return await trace_write(write_institution, changes, save=True, versions=versions)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Institution operation failed: update_institution")
        raise ToolError("No s’ha pogut completar l’operació de la institució.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def create_dataset(query: str) -> dict:
    """Run one read-only SQL SELECT on journal_entries, categories, or bank_accounts and register its result."""
    return await _run_financial_select(datasets, query)


async def _run_financial_select(registry: DatasetRegistry, query: str, *, selection_id: str | None = None) -> dict:
    try:
        return await asyncio.to_thread(registry.create, query, selection_id=selection_id)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except TableNotFoundError as exc:
        raise ToolError("A requested financial table does not exist yet.") from exc
    except (ValueError, SqlglotError, duckdb.Error) as exc:
        raise ToolError("Could not run the supplied financial SELECT.") from exc
    except (KeyError, DeltaError, OSError) as exc:
        logger.exception("Could not read financial data for a dataset")
        raise ToolError("Financial dataset storage is unavailable.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def list_datasets() -> dict:
    """List the IDs, columns and row counts of datasets retained in MCP memory."""
    return {"datasets": datasets.list()}


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False})
async def create_data_selection(query: str, selection_id: str | None = None) -> dict:
    """Save a SELECT result from journal_entries, categories, or bank_accounts.

    Pass selection_id to restrict a journal_entries query to retained rows.
    """
    selection = await _run_financial_select(data_selections, query, selection_id=selection_id)
    return {key: value for key, value in selection.items() if key != "rows"}


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def list_data_selections() -> dict:
    """List retained selection IDs, columns, row counts and truncation flags."""
    return {"selections": data_selections.list()}


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def get_data_from_selection(selection_id: str) -> dict:
    """Retrieve the stored rows and metadata for a selection ID without rerunning its SQL."""
    selection = data_selections.get(selection_id)
    if selection is None:
        raise ToolError("The data selection does not exist or has expired.")
    return selection


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def assign_journal_category_by_selection(selection_id: str, category: str) -> dict:
    """Assign an existing category by name or ID to the retained journal rows."""
    try:
        return await trace_write(data_selections.assign_journal_category_by_selection, selection_id, category)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError, pa.ArrowException) as exc:
        logger.exception("Could not assign a journal category")
        raise ToolError("Could not save the journal category assignment.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def assign_journal_category_subset(selection_id: str, category: str, record_ids: list[str], expected_name: str) -> dict:
    """Assign one active category to an explicit subset of a versioned journal selection."""
    try:
        return await trace_write(data_selections.assign_journal_category_by_selection,
                                 selection_id, category, record_ids, expected_name)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError, pa.ArrowException) as exc:
        raise ToolError("Could not save the journal category assignment.") from exc


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
async def category_hierarchy() -> dict:
    """Return category paths, classifications, dependencies and catalog revision."""
    from categories import hierarchy
    return await asyncio.to_thread(hierarchy, Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"]))


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def manage_categories(envelope: dict[str, str]) -> dict:
    """Apply one signed, confirmed tree operation at a specific catalog revision."""
    from categories import execute
    try:
        result = await trace_write(execute, Path(os.environ["ERMES_FINANCIAL_DATA_ROOT"]), envelope)
        return {"message": result}
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, TypeError, DeltaError, OSError, pa.ArrowException) as exc:
        raise ToolError("No s’ha pogut verificar o desar el canvi.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def assign_journal_categories(selection_id: str, changes: list[dict[str, str]]) -> dict:
    """Commit a batch of category changes against one retained journal version."""
    try:
        return await trace_write(data_selections.assign_journal_categories, selection_id, changes)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError, pa.ArrowException) as exc:
        raise ToolError("Could not save the journal category changes.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def assign_journal_category_by_record_id(record_id: UUID, category: str) -> dict:
    """Assign one existing category by name or ID to the journal entry with this record ID."""
    try:
        return await trace_write(data_selections.assign_journal_category_by_record_id, record_id, category)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, DeltaError, OSError, pa.ArrowException) as exc:
        logger.exception("Could not assign a journal category by record ID")
        raise ToolError("Could not save the journal category assignment.") from exc


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False})
async def auto_categorize_journal_entries(selection_id: str) -> dict:
    """Apply published deterministic category rules to the saved journal selection."""
    try:
        return await trace_write(data_selections.auto_categorize_journal_entries, selection_id)
    except SelectionUpdateError as exc:
        raise ToolError(str(exc)) from exc
    except (KeyError, ValueError, DeltaError, OSError, pa.ArrowException) as exc:
        logger.exception("Could not categorize the journal selection")
        raise ToolError("Could not apply the published category rules to the selection.") from exc


# =============================================================================
# Lazy external dependencies
# =============================================================================

_milvus_client = None
_embedding_fn = None

_milvus_client_lock = threading.Lock()
_intents_collection_lock = threading.RLock()
_embedding_fn_lock = threading.Lock()


def get_milvus_client() -> MilvusClient:
    """
    Lazily create the Milvus client.

    MCP is allowed to start even when Milvus is unavailable.
    """

    global _milvus_client

    try:
        with urlopen("http://milvus-standalone:9091/healthz", timeout=2) as response:
            if response.status != 200:
                raise OSError("Unhealthy Milvus")
    except (OSError, HTTPException) as exc:
        raise MilvusException(message="Milvus unavailable. Run task semantic:up in ermes-stack.") from exc

    if _milvus_client is not None:
        return _milvus_client

    with _milvus_client_lock:
        if _milvus_client is not None:
            return _milvus_client

        logger.info(
            "Connecting to Milvus at %s",
            MILVUS_URI,
        )

        _milvus_client = MilvusClient(
            uri=MILVUS_URI, timeout=3,
        )

        logger.info(
            "Milvus client initialized"
        )

        return _milvus_client


def reset_milvus_client():
    """
    Discard the current Milvus connection after an error.

    A later request will attempt to reconnect automatically.
    """

    global _milvus_client

    with _milvus_client_lock:
        current_client = _milvus_client
        _milvus_client = None

    if current_client is not None:
        try:
            current_client.close()

        except Exception:
            logger.debug(
                "Error closing Milvus client",
                exc_info=True,
            )


def get_embedding_function():
    """
    Lazily initialize the embedding model.

    A problem loading the model must not prevent MCP from starting.
    """

    global _embedding_fn

    if _embedding_fn is not None:
        return _embedding_fn

    with _embedding_fn_lock:
        if _embedding_fn is not None:
            return _embedding_fn

        logger.info(
            "Initializing embedding function"
        )

        from pymilvus import model
        _embedding_fn = (
            model.DefaultEmbeddingFunction()
        )

        logger.info(
            "Embedding function initialized"
        )

        return _embedding_fn


# =============================================================================
# Generic helpers
# =============================================================================

def ensure_utc_datetime(
    value: datetime,
) -> datetime:
    """
    Return a timezone-aware UTC datetime.

    FastMCP normally provides timezone-aware values, but this keeps the
    Delta schemas stable even if a naive datetime reaches the MCP tool.
    """

    if value.tzinfo is None:
        return value.replace(
            tzinfo=timezone.utc
        )

    return value.astimezone(
        timezone.utc
    )


def base64_decode(
    string: str,
) -> str:
    """
    Restore missing URL-safe Base64 padding and decode the string.
    """

    padding = (
        -len(string)
    ) % 4

    padded = (
        string
        + ("=" * padding)
    )

    return base64.urlsafe_b64decode(
        padded
    ).decode(
        "utf-8"
    )


def build_subject_response(
    ctx: Context,
    *,
    subject: str,
    text: str = "",
    routing_status: str = "ok",
    reason: str | None = None,
) -> dict:
    """
    Build the standard intent-classification response.

    routing_status:
        ok
            The classifier worked normally.

        degraded
            Classification could not be performed reliably and the caller
            should use a safe fallback.
    """

    response = {
        "text": text,
        "subject": subject,
        "routing_status": routing_status,
        "accessed_at": ctx.request_id,
    }

    if reason is not None:
        response[
            "reason"
        ] = reason

    return response


# =============================================================================
# Test tool
# =============================================================================

@mcp.tool
async def roll_dice(
    n_dice: int,
) -> list[int]:
    """
    Roll n_dice six-sided dice.
    """

    return [
        random.randint(
            1,
            6,
        )
        for _ in range(
            n_dice
        )
    ]


# =============================================================================
# Web scraping persistence
# =============================================================================

@protected_write
def _write_web_scraping_data(
    capture_time: datetime,
    data_type: str,
    data: dict[str, str],
) -> int:
    """
    Blocking Delta write executed outside the asyncio event loop.

    PyArrow is used directly; pandas is deliberately not used because
    pandas 2.3.2 crashed in the Python 3.14 image while handling datetime
    arrays.
    """

    Path(
        WEB_SCRAPING_PATH
    ).parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    capture_time = (
        ensure_utc_datetime(
            capture_time
        )
    )

    rows = [
        {
            "capture_time":
                capture_time,

            "data_type":
                data_type,

            "data_key":
                str(key),

            "data_value":
                str(value),
        }
        for key, value
        in data.items()
    ]

    if not rows:
        return 0

    table = pa.Table.from_pylist(
        rows,
        schema=WEB_SCRAPING_SCHEMA,
    )

    write_deltalake(
        WEB_SCRAPING_PATH,
        table,
        mode="append",
    )

    return len(
        rows
    )


@mcp.tool
async def add_web_scrapping_data(
    capture_time: datetime,
    data_type: str,
    data: dict[str, str],
) -> int:
    """
    Add web scraping data.

    Persistence is best-effort: a storage failure is logged and returned as
    -1 rather than killing the caller.
    """

    try:
        result = await trace_write(
            _write_web_scraping_data,
            capture_time,
            data_type,
            data,
        )

        logger.info(
            "Saved %d web scraping items",
            result,
        )

        return result

    except Exception:
        logger.exception(
            "Failed to save web scraping data"
        )

        return -1


@protected_write
def _remove_web_scraping_data():
    """
    Blocking Delta delete.
    """

    dt = DeltaTable(
        WEB_SCRAPING_PATH
    )

    dt.delete()


@mcp.tool
async def remove_web_scrapping_data() -> int:
    """
    Remove all web scraping data.
    """

    try:
        await trace_write(
            _remove_web_scraping_data
        )

        logger.info(
            "Web scraping data removed"
        )

        return 0

    except Exception:
        logger.exception(
            "Failed to remove web scraping data"
        )

        return -1


def _query_web_scraping_data(
    start_time: datetime,
    end_time: datetime,
    data_type: str,
) -> list[dict]:
    """
    Blocking Delta query using PyArrow only.
    """

    start_time = (
        ensure_utc_datetime(
            start_time
        )
    )

    end_time = (
        ensure_utc_datetime(
            end_time
        )
    )

    dt = DeltaTable(
        WEB_SCRAPING_PATH
    )

    dataset = (
        dt.to_pyarrow_dataset()
    )

    start_scalar = pa.scalar(
        start_time,
        type=UTC_TIMESTAMP,
    )

    end_scalar = pa.scalar(
        end_time,
        type=UTC_TIMESTAMP,
    )

    condition = (
        (
            ds.field(
                "capture_time"
            )
            >= start_scalar
        )
        &
        (
            ds.field(
                "capture_time"
            )
            <= end_scalar
        )
        &
        (
            ds.field(
                "data_type"
            )
            == data_type
        )
    )

    table = dataset.to_table(
        filter=condition,
        columns=[
            "capture_time",
            "data_type",
            "data_key",
            "data_value",
        ],
    )

    data_list = []

    for row in table.to_pylist():
        capture_time_value = (
            row[
                "capture_time"
            ]
        )

        if isinstance(
            capture_time_value,
            datetime,
        ):
            capture_time_text = (
                capture_time_value
                .isoformat()
            )

        else:
            capture_time_text = str(
                capture_time_value
            )

        data_list.append(
            {
                "capture_time":
                    capture_time_text,

                "data_type":
                    row[
                        "data_type"
                    ],

                "data_key":
                    row[
                        "data_key"
                    ],

                "data_value":
                    row[
                        "data_value"
                    ],
            }
        )

    return data_list


@mcp.tool(
    output_schema={
        "type": "object",
        "properties": {
            "data": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "capture_time": {
                            "type": "string",
                            "format": "date-time",
                        },
                        "data_type": {
                            "type": "string",
                        },
                        "data_key": {
                            "type": "string",
                        },
                        "data_value": {
                            "type": "string",
                        },
                    },
                },
            }
        },
    }
)
async def query_web_scrapping_data(
    start_time: datetime,
    end_time: datetime,
    data_type: str,
) -> list[dict]:
    """
    Query web scraping data.

    An unavailable/missing Delta table returns an empty list and records the
    failure in the logs rather than propagating it to routing.
    """

    try:
        data_list = await asyncio.to_thread(
            _query_web_scraping_data,
            start_time,
            end_time,
            data_type,
        )

        logger.debug(
            "Web scraping query returned %d rows",
            len(
                data_list
            ),
        )

    except Exception:
        logger.exception(
            "Error querying web scraping data"
        )

        data_list = []

    return ToolResult(
        content=[
            TextContent(
                type="text",
                text="Human-readable summary",
            )
        ],
        structured_content={
            "data":
                data_list
        },
        meta={
            "execution_time_ms":
                0
        },
    )


# =============================================================================
# Conversation persistence
# =============================================================================

@protected_write
def _write_chat_conversation_item(
    capture_time: datetime,
    session_id: str,
    user_id: str,
    who_talks: str,
    message: str,
) -> int:
    """
    Blocking Delta write using PyArrow directly.

    This intentionally avoids pandas. In the Python 3.14 MCP image,
    pandas 2.3.2 was observed to segfault while constructing
    a timezone-aware datetime DataFrame.
    """

    Path(
        CHAT_CONVERSATION_PATH
    ).parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    capture_time = (
        ensure_utc_datetime(
            capture_time
        )
    )

    table = pa.Table.from_pylist(
        [
            {
                "capture_time":
                    capture_time,

                "session_id":
                    session_id,

                "user_id":
                    user_id,

                "who_talks":
                    who_talks,

                "message":
                    message,
            }
        ],
        schema=(
            CHAT_CONVERSATION_SCHEMA
        ),
    )

    write_deltalake(
        CHAT_CONVERSATION_PATH,
        table,
        mode="append",
    )

    return len(
        message
    )


@mcp.tool
async def save_chat_conversation_item(
    capture_time: datetime,
    session_id: str,
    user_id: str,
    who_talks: str,
    message: str,
) -> int:
    """
    Persist a conversation message.

    Persistence is intentionally best-effort.

    A persistence failure MUST NOT make message routing fail.

    Returns:
        >= 0
            number of characters persisted

        -1
            persistence failed
    """

    logger.info(
        "Saving conversation item: "
        "session_id=%s user_id=%s "
        "who_talks=%s message_length=%d",
        session_id,
        user_id,
        who_talks,
        len(
            message
        ),
    )

    try:
        result = await trace_write(
            _write_chat_conversation_item,
            capture_time,
            session_id,
            user_id,
            who_talks,
            message,
        )

    except Exception:
        logger.exception(
            "Conversation persistence failed. "
            "Routing will continue."
        )

        return -1

    logger.info(
        "Conversation item saved successfully"
    )

    return result


# =============================================================================
# Intent classification
# =============================================================================

def build_intents_schema():
    schema = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=True)
    schema.add_field(field_name="id", datatype=DataType.INT64, is_primary=True)
    schema.add_field(field_name="vector", datatype=DataType.FLOAT_VECTOR, dim=768)
    schema.add_field(field_name="text", datatype=DataType.VARCHAR, max_length=512)
    schema.add_field(field_name="subject", datatype=DataType.VARCHAR, max_length=512)

    indexes = MilvusClient.prepare_index_params()
    indexes.add_index(field_name="id", index_type="AUTOINDEX")
    indexes.add_index(field_name="vector", index_type="AUTOINDEX", metric_type=load_config(INTENTS_DATA_DIR).retrieval.metric_type)
    return schema, indexes


@mcp.tool
def create_intents_schema() -> dict:
    """Build and return the intended Milvus schema and indexes for the intents collection."""
    schema, indexes = build_intents_schema()
    return {
        "collection": INTENTS_COLLECTION,
        "schema": schema.to_dict(),
        "indexes": [
            {"field_name": index.field_name, **index.get_index_configs()}
            for index in indexes
        ],
    }


def ensure_intents_collection() -> bool:
    with _intents_collection_lock:
        client = get_milvus_client()
        if client.has_collection(INTENTS_COLLECTION, timeout=10):
            return False

        schema, indexes = build_intents_schema()
        client.create_collection(
            collection_name=INTENTS_COLLECTION,
            schema=schema,
            index_params=indexes,
            timeout=60,
        )
        return True


@mcp.tool
async def create_intents_collection() -> dict:
    """Create the Milvus intents collection if it is missing. Leave an existing collection intact."""
    try:
        created = await trace_write(ensure_intents_collection)
    except MilvusException as exc:
        logger.exception("Failed to ensure the Milvus intents collection exists")
        raise ToolError(f"Could not create the Milvus intents collection: {exc.message}") from exc
    return {"collection": INTENTS_COLLECTION, "created": created}


def remove_intents_collection() -> bool:
    with _intents_collection_lock:
        client = get_milvus_client()
        if not client.has_collection(INTENTS_COLLECTION, timeout=10):
            return False

        client.drop_collection(collection_name=INTENTS_COLLECTION, timeout=60)
        return True


@mcp.tool(annotations={"destructiveHint": True, "idempotentHint": True})
async def drop_intents_collection() -> dict:
    """Permanently delete the Milvus intents collection and all stored utterances."""
    try:
        dropped = await trace_write(remove_intents_collection)
    except MilvusException as exc:
        logger.exception("Failed to drop the Milvus intents collection")
        raise ToolError(f"Could not drop the Milvus intents collection: {exc.message}") from exc
    return {"collection": INTENTS_COLLECTION, "dropped": dropped}


def read_intents() -> dict:
    client = get_milvus_client()
    if not client.has_collection(INTENTS_COLLECTION, timeout=10):
        raise ToolError(f"The Milvus collection '{INTENTS_COLLECTION}' does not exist.")

    iterator = client.query_iterator(
        collection_name=INTENTS_COLLECTION,
        batch_size=500,
        output_fields=["id", "subject", "text"],
        consistency_level="Strong",
        timeout=10,
    )
    try:
        rows = []
        while batch := iterator.next():
            rows.extend(batch)
    finally:
        iterator.close()

    rows.sort(key=lambda row: (row["subject"], row["id"]))
    return {"intents": rows}


@mcp.tool
async def list_intents() -> dict:
    """List the stored intent subjects and their example utterances from Milvus."""
    try:
        return await asyncio.to_thread(read_intents)
    except MilvusException as exc:
        logger.exception("Failed to list stored Milvus intents")
        raise ToolError(f"Could not list Milvus intents: {exc.message}") from exc


def read_intent_examples() -> dict[str, list[str]]:
    paths = sorted(INTENTS_DATA_DIR.glob("*.json"))
    if not paths:
        raise ToolError(f"No intent JSON files found in {INTENTS_DATA_DIR}.")

    examples = {}
    for path in paths:
        try:
            with path.open(encoding="utf-8") as file:
                payload = json.load(file)
        except (OSError, ValueError) as exc:
            raise ToolError(f"Could not read {path.name}: {exc}") from exc

        utterances = payload.get("utterances") if isinstance(payload, dict) else None
        if not isinstance(utterances, list) or any(
            not isinstance(text, str) or not text.strip() for text in utterances
        ):
            raise ToolError(f"{path.name} must contain an 'utterances' array of non-empty strings.")
        texts = list(dict.fromkeys(text.strip() for text in utterances))
        if any(len(value.encode("utf-8")) > 512 for value in [path.stem, *texts]):
            raise ToolError(f"A subject or utterance in {path.name} exceeds 512 UTF-8 bytes.")
        examples[path.stem] = texts

    if not any(examples.values()):
        raise ToolError("The intent JSON files contain no utterances.")
    return examples


def load_intents_from_files() -> dict:
    examples = read_intent_examples()
    with _intents_collection_lock:
        created = ensure_intents_collection()
        client = get_milvus_client()
        existing = [] if created else read_intents()["intents"]
        known = {(row["subject"], row["text"].strip()) for row in existing}
        next_id = max((row["id"] for row in existing), default=-1) + 1
        rows = []
        inserted_by_subject = {}
        for subject, texts in examples.items():
            pending = [text for text in texts if (subject, text) not in known]
            inserted_by_subject[subject] = len(pending)
            if not pending:
                continue
            vectors = get_embedding_function().encode_documents(pending)
            for text, vector in zip(pending, vectors, strict=True):
                rows.append({
                    "id": next_id,
                    "vector": vector.tolist(),
                    "text": text,
                    "subject": subject,
                })
                next_id += 1

        for offset in range(0, len(rows), 500):
            client.insert(INTENTS_COLLECTION, data=rows[offset:offset + 500], timeout=60)

        return {
            "collection": INTENTS_COLLECTION,
            "created": created,
            "inserted": len(rows),
            "skipped": sum(map(len, examples.values())) - len(rows),
            "inserted_by_subject": inserted_by_subject,
        }


@mcp.tool
async def load_intents() -> dict:
    """Embed configured intent JSON utterances and add missing examples to Milvus."""
    try:
        return await trace_write(load_intents_from_files)
    except MilvusException as exc:
        logger.exception("Failed to load intent embeddings")
        raise ToolError(f"Could not load intent embeddings: {exc.message}") from exc


@mcp.resource("resource://intents")
async def intent_examples() -> dict:
    """Supply compact intent examples from JSON even when Milvus is offline."""
    examples = await asyncio.to_thread(read_intent_examples)
    # Sample across the file so the first group of examples cannot dominate.
    samples = {}
    for subject, texts in examples.items():
        count = min(4, len(texts))
        samples[subject] = [texts[i * len(texts) // count][:160] for i in range(count)]
    return {"intents": samples}


def fetch_domains() -> dict:
    directory = Path(os.getenv("ERMES_DOMAINS_DIR", "domains"))
    return {"domains": load_domains(directory)}


@mcp.resource("resource://domains")
async def list_domains() -> dict:
    """Return the domain registry managed by Config Agent."""
    return await asyncio.to_thread(fetch_domains)


@mcp.resource("resource://domains/{domain_id}")
async def get_domain(domain_id: str) -> dict:
    """Read one domain by its canonical ID."""
    registry = await asyncio.to_thread(fetch_domains)
    for domain in registry["domains"]:
        if domain["id"] == domain_id:
            return domain
    raise ValueError("Unknown domain")


@mcp.resource(
    "resource://{question}/subject"
)
async def get_subject(
    question: str,
    ctx: Context,
) -> dict:
    """Classify a message using the current config-agent settings."""
    try:
        config = load_config(INTENTS_DATA_DIR)
    except Exception:
        logger.exception("Invalid intent classifier configuration")
        return build_subject_response(ctx, subject=DEFAULT_SUBJECT, routing_status="degraded",
                                      reason="invalid_classifier_config")
    response = await classify_question(question, ctx, config)
    response["fallback_enabled"] = config.fallback.enabled
    return response


async def classify_question(question, ctx, config):
    # Decode input
    # -------------------------------------------------------------------------

    try:
        decoded_question = (
            base64_decode(
                question
            )
        )

    except Exception:
        logger.exception(
            "Intent classification degraded: "
            "invalid Base64 question"
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason=(
                "invalid_question_encoding"
            ),
        )

    logger.info(
        "Intent classification request: %s",
        decoded_question,
    )


    # -------------------------------------------------------------------------
    # Milvus connection
    # -------------------------------------------------------------------------

    try:
        client = await asyncio.to_thread(
            get_milvus_client
        )

    except Exception:
        logger.exception(
            "Intent classification degraded: "
            "Milvus unavailable"
        )

        await asyncio.to_thread(
            reset_milvus_client
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason="milvus_unavailable",
        )


    # -------------------------------------------------------------------------
    # Embedding
    # -------------------------------------------------------------------------

    try:
        embedding_fn = (
            await asyncio.to_thread(
                get_embedding_function
            )
        )

        query_vectors = (
            await asyncio.to_thread(
                embedding_fn.encode_queries,
                [
                    decoded_question
                ],
            )
        )

    except Exception:
        logger.exception(
            "Intent classification degraded: "
            "embedding generation failed"
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason="embedding_failed",
        )


    # -------------------------------------------------------------------------
    # Collection check
    # -------------------------------------------------------------------------

    try:
        collection_exists = (
            await asyncio.to_thread(
                client.has_collection,
                collection_name=(
                    INTENTS_COLLECTION
                ),
            )
        )

    except MilvusException:
        logger.exception(
            "Intent classification degraded: "
            "failed checking Milvus collection"
        )

        await asyncio.to_thread(
            reset_milvus_client
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason="milvus_unavailable",
        )

    except Exception:
        logger.exception(
            "Intent classification degraded: "
            "unexpected collection check failure"
        )

        await asyncio.to_thread(
            reset_milvus_client
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason=(
                "milvus_collection_check_failed"
            ),
        )


    if not collection_exists:
        logger.warning(
            "Intent classification degraded: "
            "collection '%s' does not exist",
            INTENTS_COLLECTION,
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason=(
                "intents_collection_missing"
            ),
        )


    # -------------------------------------------------------------------------
    # Semantic search
    # -------------------------------------------------------------------------

    try:
        result = await asyncio.to_thread(
            search, client, INTENTS_COLLECTION, query_vectors, config.retrieval
        )
        if result:
            decision = classify(result, config)

    except MilvusException:
        logger.exception(
            "Intent classification degraded: "
            "Milvus search failed"
        )

        await asyncio.to_thread(
            reset_milvus_client
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason="milvus_search_failed",
        )

    except Exception:
        logger.exception(
            "Intent classification degraded: "
            "unexpected semantic search failure"
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason=(
                "classifier_internal_error"
            ),
        )


    # -------------------------------------------------------------------------
    # Empty search
    # -------------------------------------------------------------------------

    if not result:
        logger.warning(
            "Intent classification degraded: "
            "collection '%s' contains no searchable intents",
            INTENTS_COLLECTION,
        )

        return build_subject_response(
            ctx,
            subject=DEFAULT_SUBJECT,
            routing_status="degraded",
            reason="no_intents_available",
        )


    # -------------------------------------------------------------------------
    # Return the threshold actually used so older routers accept consensus.
    # A stale Milvus label must never become a routable intent.
    if decision["candidate"] not in {path.stem for path in INTENTS_DATA_DIR.glob("*.json")}:
        decision["reason"] = "unsupported_intent"
    logger.info("Intent classification: %s", decision)
    accepted = decision["reason"] in ("strong", "consensus")
    best = max(result, key=lambda hit: hit.score)
    response = build_subject_response(
        ctx,
        subject=best.subject if accepted else "out_of_scope",
        text=best.text if accepted else "out of scope",
    )
    return {**response, **decision}


# =============================================================================
# Main
# =============================================================================

if __name__ == "__main__":

    logger.info(
        "Starting ERMES MCP server"
    )

    mcp.run(
        transport="http",
        host="0.0.0.0",
        port=8182,
    )
