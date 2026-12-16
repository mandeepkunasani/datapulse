"""Data quality checks (a lightweight Great-Expectations-style engine).

Row-level rules produce a failing-row mask (those rows can be quarantined). Dataset-level rules
(schema, distribution, row count) pass or fail as a whole. The quality score is the mean pass rate
across rules, 0–100.
"""
import re
from dataclasses import dataclass, field
from typing import Callable

import numpy as np
import pandas as pd

from .schema import cast_column

RULE_TYPES = ["not_null", "unique", "type", "range", "allowed_values", "regex", "schema", "referential", "distribution", "row_count"]
ROW_LEVEL = {"not_null", "unique", "type", "range", "allowed_values", "regex", "referential"}


@dataclass
class QualityResult:
    score: float
    rows_checked: int
    failed_mask: pd.Series
    results: list[dict] = field(default_factory=list)

    @property
    def failed_rows(self) -> int:
        return int(self.failed_mask.sum())

    def blocking_failures(self) -> list[dict]:
        return [r for r in self.results if not r["passed"]]


def _samples(df: pd.DataFrame, mask: pd.Series, n=5) -> list[dict]:
    sub = df[mask].head(n)
    return [{k: (None if (isinstance(v, float) and np.isnan(v)) else (v.isoformat() if hasattr(v, "isoformat") else (v.item() if hasattr(v, "item") else v))) for k, v in r.items()} for r in sub.to_dict("records")]


def run_checks(df: pd.DataFrame, rules: list[dict], load_dataset: Callable[[str], pd.DataFrame] | None = None, baseline: pd.DataFrame | None = None) -> QualityResult:
    n = len(df)
    any_fail = pd.Series(False, index=df.index)
    results = []
    for rule in rules:
        t = rule.get("type")
        col = rule.get("column")
        p = rule.get("params", {}) or {}
        threshold = float(p.get("min_pass_rate", 1.0))
        label = rule.get("name") or f"{t}({col or ''})"
        mask = None
        msg = ""
        passed = True
        try:
            if t in ROW_LEVEL and t != "unique" and col not in df.columns:
                raise KeyError(f"column '{col}' missing")
            if t == "not_null":
                s = df[col]
                mask = s.isna() | (s.astype("string").str.strip() == "")
                msg = "null or empty values"
            elif t == "unique":
                cols = p.get("columns") or [col]
                missing = [c for c in cols if c not in df.columns]
                if missing:
                    raise KeyError(f"columns {missing} missing")
                mask = df.duplicated(subset=cols, keep="first")
                msg = f"duplicate values in {cols}"
            elif t == "type":
                _, mask = cast_column(df[col], p["type"])
                msg = f"values not parseable as {p['type']}"
            elif t == "range":
                v = pd.to_numeric(df[col], errors="coerce")
                lo, hi = p.get("min"), p.get("max")
                mask = pd.Series(False, index=df.index)
                if lo is not None:
                    mask |= v < float(lo)
                if hi is not None:
                    mask |= v > float(hi)
                mask |= v.isna() & df[col].notna()
                msg = f"outside [{lo}, {hi}]"
            elif t == "allowed_values":
                allowed = set(map(str, p["values"]))
                mask = df[col].notna() & ~df[col].astype(str).isin(allowed)
                msg = f"not in {sorted(allowed)[:8]}"
            elif t == "regex":
                pat = p["pattern"]
                if len(pat) > 200:
                    raise ValueError("pattern too long")
                rx = re.compile(pat)
                mask = df[col].notna() & ~df[col].astype(str).map(lambda x: bool(rx.fullmatch(x)))
                msg = f"does not match /{pat}/"
            elif t == "referential":
                if not load_dataset:
                    raise ValueError("no dataset loader")
                ref = load_dataset(p["dataset"])
                keys = set(ref[p.get("ref_column", col)].dropna().astype(str))
                mask = df[col].notna() & ~df[col].astype(str).isin(keys)
                msg = f"no matching {p.get('ref_column', col)} in {p['dataset']}"
            elif t == "schema":
                expected = p.get("columns", [])
                missing = [c for c in expected if c not in df.columns]
                extra = [c for c in df.columns if c not in expected] if p.get("strict") else []
                passed = not missing and not extra
                msg = "schema matches" if passed else f"missing {missing}" + (f", unexpected {extra}" if extra else "")
            elif t == "row_count":
                mn = int(p.get("min", 1))
                passed = n >= mn
                msg = f"{n} rows (min {mn})"
            elif t == "distribution":
                if baseline is None or col not in baseline.columns or not len(baseline):
                    passed, msg = True, "no baseline version yet; skipped"
                else:
                    cur, base = pd.to_numeric(df[col], errors="coerce"), pd.to_numeric(baseline[col], errors="coerce")
                    bm, cm = base.mean(), cur.mean()
                    shift = abs(cm - bm) / abs(bm) * 100 if bm else 0.0
                    null_shift = abs(cur.isna().mean() - base.isna().mean()) * 100
                    limit = float(p.get("max_mean_shift_pct", 25))
                    passed = shift <= limit and null_shift <= float(p.get("max_null_shift_pct", 20))
                    msg = f"mean {cm:.3f} vs baseline {bm:.3f} ({shift:.1f}% shift, limit {limit}%); null-rate shift {null_shift:.1f}pp"
            else:
                raise ValueError(f"unknown rule type {t}")
        except (KeyError, ValueError, re.error) as e:
            results.append({"rule": label, "type": t, "column": col, "passed": False, "failed_count": n, "pass_rate": 0.0, "message": f"rule error: {e}", "samples": [], "row_level": False})
            continue
        if mask is not None:
            mask = mask.fillna(False).astype(bool)
            failed = int(mask.sum())
            rate = 1 - failed / n if n else 1.0
            passed = rate >= threshold
            any_fail |= mask
            results.append({"rule": label, "type": t, "column": col, "passed": passed, "failed_count": failed, "pass_rate": round(rate, 4),
                            "message": f"{failed} rows {msg}" if failed else "all rows pass", "samples": _samples(df, mask), "row_level": True})
        else:
            results.append({"rule": label, "type": t, "column": col, "passed": passed, "failed_count": 0 if passed else 1, "pass_rate": 1.0 if passed else 0.0,
                            "message": msg, "samples": [], "row_level": False})
    score = round(100 * float(np.mean([r["pass_rate"] for r in results])), 2) if results else 100.0
    return QualityResult(score=score, rows_checked=n, failed_mask=any_fail, results=results)
