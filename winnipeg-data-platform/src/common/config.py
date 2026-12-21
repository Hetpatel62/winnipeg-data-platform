"""Central config. Runs locally by default; switches to Databricks/Unity Catalog automatically."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
ENV = os.getenv("PIPELINE_ENV", "dev")                      # dev | test | prod
CATALOG = f"winnipeg_{ENV}"                                  # Databricks only
BRONZE, SILVER, GOLD, OPS = "bronze", "silver", "gold", "ops"

DATA_DIR = Path(os.getenv("WDP_DATA", ROOT / "data"))        # simulated source systems + landing files
WAREHOUSE = Path(os.getenv("WDP_WAREHOUSE", ROOT / "warehouse")) / ENV
REPORT_DIR = Path(os.getenv("WDP_REPORTS", ROOT / "reports"))
SOURCE_DB = DATA_DIR / "source.db"                           # SQLite stand-in for Azure SQL
LANDING = DATA_DIR / "landing"

USE_LIVE_API = os.getenv("WDP_LIVE_API") == "1"              # real Winnipeg Open Data 311 API
OPEN_311_URL = "https://data.winnipeg.ca/resource/4her-3th5.json"  # verify dataset id on data.winnipeg.ca
JDBC_URL = os.getenv("SOURCE_JDBC_URL", "")                  # Databricks mode: Azure SQL
JDBC_USER = os.getenv("SOURCE_DB_USER", "")
JDBC_PASSWORD = os.getenv("SOURCE_DB_PASSWORD", "")
ALERT_WEBHOOK = os.getenv("ALERT_WEBHOOK_URL", "")           # Teams/Slack incoming webhook (optional)
SALT = os.getenv("PII_HASH_SALT", "dev-only-salt")
RETRY_DELAY = float(os.getenv("WDP_RETRY_DELAY", "15" if ON_DATABRICKS else "0.1"))
