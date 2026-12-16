"""Schema inference, field mapping, type casting and duplicate detection."""
import re

import numpy as np
import pandas as pd

TYPES = ("string", "integer", "float", "boolean", "timestamp", "date")
_BOOL = {"true", "false", "1", "0", "yes", "no", "t", "f", "y", "n"}
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def safe_ident(name: str) -> str:
    """Normalise a column/dataset name to a safe SQL identifier."""
    s = re.sub(r"[^A-Za-z0-9_]", "_", str(name).strip()).strip("_").lower() or "col"
    if s[0].isdigit():
        s = "c_" + s
    return s[:63]


def _infer_series(s: pd.Series) -> str:
    if pd.api.types.is_bool_dtype(s):
        return "boolean"
    if pd.api.types.is_integer_dtype(s):
        return "integer"
    if pd.api.types.is_float_dtype(s):
        nn = s.dropna()
        return "integer" if len(nn) and (nn == nn.round()).all() and nn.abs().max() < 2**53 else "float"
    if pd.api.types.is_datetime64_any_dtype(s):
        return "timestamp"
    nn = s.dropna().astype(str).str.strip()
    nn = nn[nn != ""]
    if not len(nn):
        return "string"
    sample = nn.head(500)
    if sample.str.lower().isin(_BOOL).all() and sample.str.lower().isin({"true", "false", "yes", "no", "t", "f"}).any():
        return "boolean"
    if pd.to_numeric(sample, errors="coerce").notna().mean() >= 0.98:
        nums = pd.to_numeric(sample, errors="coerce").dropna()
        return "integer" if (nums == nums.round()).all() and not sample.str.contains(r"\.").any() else "float"
    if sample.str.match(r"^\d{4}-\d{2}-\d{2}$").mean() >= 0.98:
        return "date"
    if sample.str.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}").mean() >= 0.98:
        return "timestamp"
    return "string"


def infer_schema(df: pd.DataFrame) -> list[dict]:
    out = []
    for c in df.columns:
        s = df[c]
        out.append({"name": str(c), "type": _infer_series(s), "nullable": bool(s.isna().any() or (s.astype(str).str.strip() == "").any()),
                    "null_fraction": round(float(s.isna().mean()), 4), "distinct": int(s.nunique(dropna=True)),
                    "sample": [None if (isinstance(v, float) and np.isnan(v)) else str(v) for v in s.dropna().head(3).tolist()]})
    return out


def apply_mapping(df: pd.DataFrame, mapping: dict[str, str] | None) -> pd.DataFrame:
    """Rename source columns to target names; unmapped columns keep a normalised name. Columns mapped to '' are dropped."""
    mapping = mapping or {}
    drop = [k for k, v in mapping.items() if v == "" and k in df.columns]
    df = df.drop(columns=drop)
    return df.rename(columns={c: safe_ident(mapping.get(c) or c) for c in df.columns})


def cast_column(s: pd.Series, typ: str) -> tuple[pd.Series, pd.Series]:
    """Cast a series. Returns (cast_series, invalid_mask) where invalid = non-null input that failed to cast."""
    present = s.notna() & (s.astype(str).str.strip() != "")
    if typ == "integer":
        out = pd.to_numeric(s, errors="coerce")
        bad = present & (out.isna() | (out.notna() & (out != out.round())))
        return out.where(~bad).astype("Int64"), bad
    if typ == "float":
        out = pd.to_numeric(s, errors="coerce").astype("float64")
        return out, present & out.isna()
    if typ == "boolean":
        m = s.astype(str).str.strip().str.lower().map({"true": True, "1": True, "yes": True, "t": True, "y": True, "false": False, "0": False, "no": False, "f": False, "n": False})
        if pd.api.types.is_bool_dtype(s):
            m = s
        return m.astype("boolean"), present & m.isna()
    if typ in ("timestamp", "date"):
        out = pd.to_datetime(s, errors="coerce", utc=True, format="mixed").dt.tz_localize(None)
        if typ == "date":
            out = out.dt.normalize()
        return out, present & out.isna()
    out = s.astype("string").where(present)
    return out, pd.Series(False, index=s.index)


def coerce_to_schema(df: pd.DataFrame, schema: list[dict]) -> tuple[pd.DataFrame, pd.Series, dict]:
    """Cast every column to its declared type. Returns (df, invalid_row_mask, {column: invalid_count})."""
    invalid = pd.Series(False, index=df.index)
    errors = {}
    df = df.copy()
    for col in schema:
        name = col["name"]
        if name not in df.columns:
            continue
        df[name], bad = cast_column(df[name], col["type"])
        if bad.any():
            errors[name] = int(bad.sum())
            invalid |= bad
    return df, invalid, errors


def duplicate_mask(df: pd.DataFrame, keys: list[str] | None = None) -> pd.Series:
    keys = [k for k in (keys or []) if k in df.columns] or None
    return df.duplicated(subset=keys, keep="first")
