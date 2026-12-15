import os
from pathlib import Path

EMPIRE_CONNECTION_URL = os.environ.get('EMPIRE_CONNECTION_URL', None)
LAKEHOUSE_URL = os.environ.get('LAKEHOUSE_URL', 'https://core.fuga.cloud:8080')
LAKEHOUSE_S3_BUCKET = os.environ.get('LAKEHOUSE_S3_BUCKET', 'lakehouse')
LAKEHOUSE_S3_ACCESS_KEY = os.environ.get('LAKEHOUSE_S3_ACCESS_KEY', None)
LAKEHOUSE_S3_SECRET_KEY = os.environ.get('LAKEHOUSE_S3_SECRET_KEY', None)
LAKEHOUSE_HIVE_URI = os.environ.get('LAKEHOUSE_HIVE_URI', 'thrift://hive-metastore.hive.svc.cluster.local:9083')
LAKEHOUSE_POSTGRESQL_CONNECTION_URL = os.environ.get('POSTGRESQL_CONNECTION_URL', None)

# Empire / Dynamics 365
# ==========================================
# EMPIRE COMPANY DISCOVERY
# ==========================================

EMPIRE_COMPANIES_SOURCE = "Zig"
EMPIRE_COMPANIES_SCHEMA = "tablesFinance/v2.3"

EMPIRE_CLIENT_ID = os.environ.get("EMPIRE_CLIENT_ID")
EMPIRE_CLIENT_SECRET = os.environ.get("EMPIRE_CLIENT_SECRET")
EMPIRE_TENANT = os.environ.get("EMPIRE_TENANT")
EMPIRE_USERNAME = os.environ.get("EMPIRE_USERNAME")
EMPIRE_PASSWORD = os.environ.get("EMPIRE_PASSWORD")
EMPIRE_AUTHORITY_URL = os.environ.get("EMPIRE_AUTHORITY_URL")
EMPIRE_SCOPE = os.environ.get("EMPIRE_SCOPE")

EMPIRE_COMPANY = os.environ.get(
    "EMPIRE_COMPANY", "Omniawonen"
)

EMPIRE_ODATA_TENANT = os.environ.get(
    "EMPIRE_ODATA_TENANT", "default"
)

EMPIRE_PAGE_SIZE = int(
    os.environ.get("EMPIRE_PAGE_SIZE", "5000")
)

# Empire API endpoints

EMPIRE_ENDPOINTS = {
    "finance": {
        "source": "zig",
        "schema": "tablesFinance/v2.3",
        "enabled": True,
    },
    "housing": {
        "source": "zig",
        "schema": "tablesHousing/v2.3",
        "enabled": True,
    },
    "general": {
        "source": "zig",
        "schema": "tablesGeneral/v2.3",
        "enabled": True,
    },
    "realestate": {
        "source": "zig",
        "schema": "tablesRealEstate/v2.3",
        "enabled": True,
    },
}

# Default precision for variable-scale decimals
EMPIRE_DECIMAL_PRECISION = 38
EMPIRE_DECIMAL_SCALE = 18

EMPIRE_ALLOWED_HOSTS = {
    "api.dynamicsempire.nl",
    "api.businesscentral.dynamics.com",
}

EMPIRE_WATERMARK_COLUMNS = (
    "lastDateModified",
    "lastModifiedDateTime",
    "systemModifiedAt",
)

EMPIRE_WATERMARK_TEST_DATE = "2020-01-01"

# ==========================================
# METADATA CONFIGURATION
# ==========================================

DAGS_DIR = Path(__file__).resolve().parents[2]

METADATA_DIR = DAGS_DIR / "metadata"

EMPIRE_METADATA_DIR = METADATA_DIR / "empire"

def get_empire_metadata_dir(
    source: str,
    schema: str
) -> Path:

    return (
        EMPIRE_METADATA_DIR
        / source
        / schema
    )

# ==========================================
# EMPIRE OPERATIONAL CONFIGURATION
# ==========================================

EMPIRE_CONNECTION_ID = os.environ.get(
    "EMPIRE_CONNECTION_ID",
    "empire_production"
)

EMPIRE_DEFAULT_PAGE_SIZE = 5000

EMPIRE_DEFAULT_BATCH_SIZE = 50000

EMPIRE_DEFAULT_WATERMARK_OVERLAP_SECONDS = 300

EMPIRE_DEFAULT_RECONCILIATION_ENABLED = True

EMPIRE_DEFAULT_COMPANY_ENABLED = False

EMPIRE_DEFAULT_ENDPOINT_ENABLED = False

EMPIRE_DEFAULT_TABLE_ENABLED = False


# # Local settings
# if POSTGRESQL_CONNECTION_URL is None:
#     server = "localhost"
#     database = "lakehouse"
#     username = "lakehouse"
#     password = "VtRer2ulFmndAZspXUhw"
#     port = 9432
#     extra_parameters = "?sslmode=disable"
#     # Format: postgresql://user:pass@host:5432/dbname
#     POSTGRESQL_CONNECTION_URL = f"postgresql://{username}:{password}@{server}:{port}/{database}{extra_parameters}"

