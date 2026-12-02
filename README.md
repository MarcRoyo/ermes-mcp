# ermes-mcp

## Financial data selections

- `create_data_selection` accepts a SQL `query` and returns the selection's
  `id`, `columns`, `row_count`, and `truncated` flag.
- `list_data_selections` returns metadata for retained selections under
  `selections`.
- `get_data_from_selection` accepts `{"selection_id": "<id>"}` and returns the
  selection metadata and original `rows`. Each cell is a string or JSON null.

Selections support one read-only DuckDB `SELECT` over the financial Delta
tables `journal_entries` and `categories`. For example, pass
`SELECT operation_date, description, amount FROM journal_entries WHERE category_id IS NULL`
as the query to select uncategorized entries.

Each selection holds a snapshot of up to 200 result rows. Use `truncated` to
detect a capped result, and use `ORDER BY` with `LIMIT` and `OFFSET` to select
specific pages. The MCP process shares the most recent 100 selections across
its clients and clears them on restart. An expired or unknown ID returns a tool
error. The ID refers to the stored result as a whole.

## Financial datasets

Call `create_dataset` with a SQL `query` string. It runs one read-only `SELECT` against
`journal_entries` and/or `categories` on the financial Delta volume. For example:

```json
{"query": "SELECT j.operation_date, j.amount, c.name AS category FROM journal_entries j LEFT JOIN categories c ON j.category_id = c.id"}
```

The result includes the dataset `id`, column names, rows, returned row count, and a
`truncated` flag. Cells are strings or JSON null. Results contain up to 200 rows.
Use `ORDER BY` with `LIMIT` and `OFFSET` for repeatable pagination.

`list_datasets` returns metadata for the most recent 100 results. The registry is
shared by clients of the MCP process and clears on restart. In the stack, the
financial volume is mounted read-only in MCP and its host port listens on loopback.
