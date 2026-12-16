"""Declarative, safe transformation engine.

Transformations are JSON step lists stored in Postgres so pipelines are reproducible. Nothing a user
types is executed as code: derived-column expressions are parsed with `ast` and evaluated by a small
whitelisted interpreter over pandas Series (no attribute access, no imports, no subscripts, no lambdas).
"""
import ast
import math
import operator
from typing import Callable

import numpy as np
import pandas as pd

from .schema import cast_column, safe_ident


class TransformError(ValueError):
    pass


# ---------------- safe expression evaluation ----------------
_BIN = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv,
        ast.Mod: operator.mod, ast.FloorDiv: operator.floordiv, ast.Pow: operator.pow}
_CMP = {ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Gt: operator.gt, ast.GtE: operator.ge, ast.Lt: operator.lt, ast.LtE: operator.le}


def _s(v, df):
    return v if isinstance(v, pd.Series) else pd.Series([v] * len(df), index=df.index)


FUNCS: dict[str, Callable] = {
    "abs": lambda df, x: _s(x, df).abs(),
    "round": lambda df, x, n=0: _s(x, df).astype(float).round(int(n)),
    "upper": lambda df, x: _s(x, df).astype("string").str.upper(),
    "lower": lambda df, x: _s(x, df).astype("string").str.lower(),
    "trim": lambda df, x: _s(x, df).astype("string").str.strip(),
    "length": lambda df, x: _s(x, df).astype("string").str.len(),
    "concat": lambda df, *xs: pd.concat([_s(x, df).astype("string").fillna("") for x in xs], axis=1).agg("".join, axis=1),
    "coalesce": lambda df, *xs: pd.concat([_s(x, df) for x in xs], axis=1).bfill(axis=1).iloc[:, 0],
    "log": lambda df, x: np.log(_s(x, df).astype(float)),
    "sqrt": lambda df, x: np.sqrt(_s(x, df).astype(float)),
    "if_else": lambda df, c, a, b: pd.Series(np.where(_s(c, df).fillna(False).astype(bool), _s(a, df), _s(b, df)), index=df.index),
    "is_null": lambda df, x: _s(x, df).isna(),
    "to_number": lambda df, x: pd.to_numeric(_s(x, df), errors="coerce"),
    "to_date": lambda df, x: pd.to_datetime(_s(x, df), errors="coerce", utc=True, format="mixed").dt.tz_localize(None),
    "col": None,  # handled specially: col("Column With Spaces")
}
MAX_EXPR_LEN = 500


def eval_expression(expr: str, df: pd.DataFrame) -> pd.Series:
    if not expr or len(expr) > MAX_EXPR_LEN:
        raise TransformError("Expression is empty or too long")
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError as e:
        raise TransformError(f"Invalid expression: {e.msg}")

    def ev(n):
        if isinstance(n, ast.Expression):
            return ev(n.body)
        if isinstance(n, ast.Constant) and isinstance(n.value, (int, float, str, bool, type(None))):
            return n.value
        if isinstance(n, ast.Name):
            if n.id in ("True", "False", "None"):
                return {"True": True, "False": False, "None": None}[n.id]
            if n.id not in df.columns:
                raise TransformError(f"Unknown column '{n.id}'")
            return df[n.id]
        if isinstance(n, ast.BinOp) and type(n.op) in _BIN:
            l, r = ev(n.left), ev(n.right)
            if isinstance(n.op, ast.Pow) and isinstance(r, (int, float)) and abs(r) > 10:
                raise TransformError("Exponent too large")
            if isinstance(n.op, ast.Add) and (isinstance(l, str) or isinstance(r, str)):
                return _s(l, df).astype("string") + _s(r, df).astype("string")
            with np.errstate(all="ignore"):
                out = _BIN[type(n.op)](l, r)
            return out.replace([np.inf, -np.inf], np.nan) if isinstance(out, pd.Series) else out
        if isinstance(n, ast.UnaryOp):
            v = ev(n.operand)
            if isinstance(n.op, ast.USub):
                return -v
            if isinstance(n.op, ast.UAdd):
                return v
            if isinstance(n.op, ast.Not):
                return ~_s(v, df).astype(bool)
        if isinstance(n, ast.Compare) and len(n.ops) == 1 and type(n.ops[0]) in _CMP:
            return _CMP[type(n.ops[0])](ev(n.left), ev(n.comparators[0]))
        if isinstance(n, ast.BoolOp):
            vals = [_s(ev(v), df).fillna(False).astype(bool) for v in n.values]
            out = vals[0]
            for v in vals[1:]:
                out = (out & v) if isinstance(n.op, ast.And) else (out | v)
            return out
        if isinstance(n, ast.IfExp):
            return FUNCS["if_else"](df, ev(n.test), ev(n.body), ev(n.orelse))
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in FUNCS and not n.keywords:
            if n.func.id == "col":
                if len(n.args) != 1 or not isinstance(n.args[0], ast.Constant) or n.args[0].value not in df.columns:
                    raise TransformError("col() needs one existing column name")
                return df[n.args[0].value]
            if len(n.args) > 8:
                raise TransformError("Too many arguments")
            return FUNCS[n.func.id](df, *[ev(a) for a in n.args])
        raise TransformError(f"Unsupported syntax: {type(n).__name__}")

    out = ev(tree)
    return _s(out, df)


# ---------------- steps ----------------
OPS = {
    "eq": lambda s, v: s == v, "ne": lambda s, v: s != v, "gt": lambda s, v: s > v, "gte": lambda s, v: s >= v,
    "lt": lambda s, v: s < v, "lte": lambda s, v: s <= v, "in": lambda s, v: s.isin(v if isinstance(v, list) else [v]),
    "not_in": lambda s, v: ~s.isin(v if isinstance(v, list) else [v]), "contains": lambda s, v: s.astype("string").str.contains(str(v), regex=False, na=False),
    "starts_with": lambda s, v: s.astype("string").str.startswith(str(v), na=False), "is_null": lambda s, v: s.isna(), "not_null": lambda s, v: s.notna(),
    "between": lambda s, v: s.between(v[0], v[1]),
}
AGGS = {"sum", "mean", "min", "max", "count", "nunique", "median", "std", "first", "last"}
DT_PARTS = {"year": lambda s: s.dt.year, "month": lambda s: s.dt.month, "day": lambda s: s.dt.day, "hour": lambda s: s.dt.hour,
            "weekday": lambda s: s.dt.day_name(), "week": lambda s: s.dt.isocalendar().week.astype("Int64"), "date": lambda s: s.dt.normalize(),
            "quarter": lambda s: s.dt.quarter}
TRUNC = {"minute": "min", "hour": "h", "day": "D"}


def _need(df: pd.DataFrame, cols):
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise TransformError(f"Unknown column(s): {missing}. Available: {list(df.columns)[:30]}")


def _coerce_value(s: pd.Series, v):
    if pd.api.types.is_datetime64_any_dtype(s) and v is not None:
        return [pd.Timestamp(x) for x in v] if isinstance(v, list) else pd.Timestamp(v)
    if pd.api.types.is_numeric_dtype(s) and isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            return v
    return v


def apply_step(df: pd.DataFrame, step: dict, load_dataset: Callable[[str], pd.DataFrame] | None = None) -> pd.DataFrame:
    t = step.get("type")
    if t == "select":
        _need(df, step["columns"])
        return df[step["columns"]]
    if t == "rename":
        _need(df, step["mapping"].keys())
        return df.rename(columns={k: safe_ident(v) for k, v in step["mapping"].items()})
    if t == "filter":
        conds = []
        for c in step.get("conditions", []):
            _need(df, [c["column"]])
            op = OPS.get(c["op"])
            if not op:
                raise TransformError(f"Unknown operator {c['op']}")
            conds.append(op(df[c["column"]], _coerce_value(df[c["column"]], c.get("value"))).fillna(False))
        if not conds:
            return df
        mask = conds[0]
        for m in conds[1:]:
            mask = (mask | m) if step.get("logic") == "or" else (mask & m)
        return df[mask.astype(bool)]
    if t == "cast":
        _need(df, [step["column"]])
        out = df.copy()
        out[step["column"]], _ = cast_column(df[step["column"]], step["to"])
        return out
    if t == "fill_null":
        _need(df, [step["column"]])
        out = df.copy()
        s = out[step["column"]]
        strat = step.get("strategy", "constant")
        if strat == "constant":
            out[step["column"]] = s.fillna(step.get("value"))
        elif strat in ("mean", "median"):
            out[step["column"]] = s.fillna(getattr(pd.to_numeric(s, errors="coerce"), strat)())
        elif strat == "mode":
            m = s.mode(dropna=True)
            out[step["column"]] = s.fillna(m.iloc[0] if len(m) else None)
        elif strat == "ffill":
            out[step["column"]] = s.ffill()
        else:
            raise TransformError(f"Unknown fill strategy {strat}")
        return out
    if t == "drop_null":
        cols = step.get("columns") or None
        if cols:
            _need(df, cols)
        return df.dropna(subset=cols)
    if t == "dedupe":
        keys = step.get("keys") or None
        if keys:
            _need(df, keys)
        return df.drop_duplicates(subset=keys, keep=step.get("keep", "first"))
    if t == "join":
        if not load_dataset:
            raise TransformError("Joins need a dataset loader")
        right = load_dataset(step["dataset"])
        _need(df, [step["left_on"]])
        if step["right_on"] not in right.columns:
            raise TransformError(f"Join column '{step['right_on']}' not in dataset {step['dataset']}")
        if step.get("columns"):
            right = right[list(dict.fromkeys([step["right_on"], *step["columns"]]))]
        how = step.get("how", "left")
        if how not in ("left", "inner", "right", "outer"):
            raise TransformError("join 'how' must be left/inner/right/outer")
        out = df.merge(right, how=how, left_on=step["left_on"], right_on=step["right_on"], suffixes=("", "_right"))
        if step["left_on"] != step["right_on"] and step["right_on"] in out.columns:
            out = out.drop(columns=[step["right_on"]])
        return out
    if t == "group_by":
        keys = step.get("keys", [])
        _need(df, keys)
        named = {}
        for a in step["aggregations"]:
            if a["func"] not in AGGS:
                raise TransformError(f"Unknown aggregation {a['func']}")
            col = a.get("column") or (keys[0] if keys else df.columns[0])
            _need(df, [col])
            named[safe_ident(a.get("alias") or f"{a['func']}_{col}")] = pd.NamedAgg(column=col, aggfunc=a["func"])
        if not keys:
            return pd.DataFrame([{k: df[v.column].agg(v.aggfunc) for k, v in named.items()}])
        return df.groupby(keys, dropna=False).agg(**named).reset_index()
    if t == "derive":
        out = df.copy()
        out[safe_ident(step["name"])] = eval_expression(step["expression"], df)
        return out
    if t == "datetime":
        _need(df, [step["column"]])
        out = df.copy()
        s = pd.to_datetime(out[step["column"]], errors="coerce", utc=True, format="mixed").dt.tz_localize(None)
        if step.get("truncate"):
            if step["truncate"] not in TRUNC:
                raise TransformError("truncate must be minute/hour/day")
            out[safe_ident(step.get("output") or f"{step['column']}_{step['truncate']}")] = s.dt.floor(TRUNC[step["truncate"]])
        for p in step.get("parts", []):
            if p not in DT_PARTS:
                raise TransformError(f"Unknown date part {p}")
            out[f"{step.get('prefix', step['column'])}_{p}"] = DT_PARTS[p](s)
        return out
    if t == "sort":
        _need(df, step["by"])
        return df.sort_values(step["by"], ascending=step.get("ascending", True))
    if t == "limit":
        return df.head(int(step["n"]))
    raise TransformError(f"Unknown step type '{t}'")


STEP_TYPES = ["select", "rename", "filter", "cast", "fill_null", "drop_null", "dedupe", "join", "group_by", "derive", "datetime", "sort", "limit"]


def run_steps(df: pd.DataFrame, steps: list[dict], load_dataset=None, trace: bool = False):
    """Apply steps in order. With trace=True also returns per-step row counts for previews."""
    log = []
    for i, step in enumerate(steps):
        before = len(df)
        try:
            df = apply_step(df, step, load_dataset)
        except TransformError as e:
            raise TransformError(f"Step {i + 1} ({step.get('type')}): {e}")
        except KeyError as e:
            raise TransformError(f"Step {i + 1} ({step.get('type')}): missing setting {e}")
        log.append({"step": i + 1, "type": step.get("type"), "rows_in": before, "rows_out": len(df), "columns": list(df.columns)})
    df = df.reset_index(drop=True)
    return (df, log) if trace else df
