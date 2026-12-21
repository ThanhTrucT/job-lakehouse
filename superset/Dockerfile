FROM apache/superset:6.1.0

# Đảm bảo có driver PostgreSQL (dùng cho cả database cấu hình lẫn database analytics)
USER root
RUN . /app/.venv/bin/activate && uv pip install --no-cache psycopg2-binary
USER superset
