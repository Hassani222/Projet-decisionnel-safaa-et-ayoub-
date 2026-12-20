import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)
# Dashboards : rafraîchissement automatique possible (par défaut désactivé côté dashboard).
FEATURE_FLAGS = {"DASHBOARD_RBAC": True}

# Airflow (8080) et Superset (8088) sont deux applications Flask sur "localhost" : le navigateur ne sépare pas
# les cookies par port, donc deux cookies "session" s'écrasent ("The CSRF session token is missing").
SESSION_COOKIE_NAME = "superset_session"
