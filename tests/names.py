"""Object names for the tests, from the metadata: a renamed schema or pipeline does not break them."""
from pathlib import Path

from sdg_meta.loader import load, raw_schema

META = load(Path(__file__).resolve().parents[1])
PIPELINE = META.entities["customer"]["pipeline"]
DATABASE = META.platform["environments"]["dev"]["database"]
SCHEMAS = {**META.platform["schemas"], "raw": raw_schema(META.platform, META.entities["customer"])}
RAW, STAGING, RAW_VAULT, BUSINESS_VAULT, PERSONAL, MART, CONTROL = (
    f"{DATABASE}.{SCHEMAS[k]}" for k in ("raw", "staging", "raw_vault", "business_vault", "personal", "mart", "control"))
