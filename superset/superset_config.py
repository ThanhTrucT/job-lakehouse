"""Cấu hình Superset: đọc bí mật từ biến môi trường, lưu cấu hình vào Postgres."""
import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{quote_plus(os.environ['POSTGRES_USER'])}:{quote_plus(os.environ['POSTGRES_PASSWORD'])}"
    "@postgres:5432/superset"
)