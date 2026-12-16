"""Read-only SQL enforcement shared by the analytics workspace and PostgreSQL source queries.

Defence in depth: (1) parse with sqlglot and allow exactly one SELECT-type statement, (2) block
file/network/system functions, (3) the engines themselves run read-only (DuckDB with external access
disabled and configuration locked; Postgres sessions set READ ONLY with a statement timeout).
"""
import sqlglot
from sqlglot import exp


class UnsafeQuery(ValueError):
    pass


BLOCKED_FUNCTIONS = {
    "read_csv", "read_csv_auto", "read_parquet", "read_json", "read_json_auto", "read_ndjson", "read_text", "read_blob", "parquet_scan",
    "glob", "sniff_csv", "query", "query_table", "getenv", "current_setting", "set_config", "pg_read_file", "pg_read_binary_file",
    "pg_ls_dir", "pg_sleep", "lo_import", "lo_export", "dblink", "copy", "load", "install", "attach", "system", "shell",
    "duckdb_secrets", "duckdb_settings", "duckdb_extensions", "pg_stat_file",
}
ALLOWED_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except)


def check_select(sql: str, dialect: str = "duckdb") -> str:
    sql = (sql or "").strip().rstrip(";").strip()
    if not sql:
        raise UnsafeQuery("Query is empty")
    if len(sql) > 20000:
        raise UnsafeQuery("Query too long")
    try:
        stmts = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except sqlglot.errors.ParseError as e:
        raise UnsafeQuery(f"Could not parse SQL: {str(e).splitlines()[0]}")
    if len(stmts) != 1:
        raise UnsafeQuery("Exactly one statement is allowed")
    root = stmts[0]
    if not isinstance(root, ALLOWED_ROOTS):
        raise UnsafeQuery(f"Only read-only SELECT queries are allowed (got {root.key.upper()})")
    for node in root.walk():
        if isinstance(node, (exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop, exp.Alter, exp.Command, exp.Merge, exp.Into)):
            raise UnsafeQuery("Data-modifying statements are not allowed")
        if isinstance(node, exp.Func):
            name = (node.sql_name() if not isinstance(node, exp.Anonymous) else node.name).lower()
            if name in BLOCKED_FUNCTIONS:
                raise UnsafeQuery(f"Function '{name}' is not allowed")
        if isinstance(node, exp.Table):
            # table references must be plain identifiers, never file paths or URLs
            tname = node.name or ""
            if any(ch in tname for ch in "/\\:.") or tname.lower().endswith((".csv", ".parquet", ".json")):
                raise UnsafeQuery("Direct file or URL access is not allowed; query catalogued datasets by name")
            if node.args.get("catalog") or (node.args.get("db") and node.db.lower() in ("information_schema", "pg_catalog", "duckdb", "system")):
                raise UnsafeQuery("System catalogs are not queryable")
    return sql
