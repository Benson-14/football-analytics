"""
Apache Superset Configuration for Football Analytics
"""

# Flask App Secret Key
SECRET_KEY = 'superset_secret_key_change_this_in_production'

# SQLAlchemy Database URI (using SQLite for simplicity)
SQLALCHEMY_DATABASE_URI = 'sqlite:////app/superset_home/superset.db'

# Disable CSRF for easier API access (enable in production)
WTF_CSRF_ENABLED = False

# Enable file uploads
ENABLE_PROXY_FIX = True

# DuckDB connection settings
PREVENT_UNSAFE_DB_CONNECTIONS = False

# Superset specific settings
SUPERSET_WEBSERVER_PORT = 8088
SUPERSET_WEBSERVER_TIMEOUT = 300

# Cache configuration
CACHE_CONFIG = {
    'CACHE_TYPE': 'SimpleCache',
    'CACHE_DEFAULT_TIMEOUT': 300
}

# Feature flags
FEATURE_FLAGS = {
    'ENABLE_TEMPLATE_PROCESSING': True,
    'DASHBOARD_NATIVE_FILTERS': True,
    'DASHBOARD_CROSS_FILTERS': True,
    'THUMBNAILS': False,
    'DASHBOARD_RBAC': False,
}

# Row limit for SQL queries
ROW_LIMIT = 10000
SQL_MAX_ROW = 50000

# Allow DuckDB connections
ALLOWED_EXTRA_AUTHENTICATIONS = {
    'duckdb': True
}
