# utils/quality_checks.py
from datetime import datetime

def normalize_timestamp(ts):
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None

def coerce_numeric(x):
    try:
        return float(x)
    except Exception:
        return None

def normalize_string_field(s):
    if s is None:
        return None
    return str(s).strip().lower()

def is_plausible_value(v):
    # ejemplo: si es un sensor físico, valores ridículos tipo -9999 los marcamos inválidos
    return -1000 < v < 1_000_000
