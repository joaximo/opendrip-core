FROM python:3.14-slim

WORKDIR /app

# Install pinned, hash-verified dependencies first (better layer caching,
# and a compromised upstream release can't slip in unnoticed).
# Regenerate after changing pyproject.toml:
#   uv pip compile pyproject.toml -o requirements.lock --python-version 3.14 --generate-hashes --upgrade --exclude-newer "7 days"
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock

COPY pyproject.toml .
COPY README.md config.example.json ./
COPY src/ src/
RUN pip install --no-cache-dir --no-deps .

RUN useradd --create-home appuser && mkdir /data && chown appuser:appuser /data
USER appuser

CMD ["python", "-m", "opendrip", "worker"]
