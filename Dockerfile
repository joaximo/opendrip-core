FROM python:3.14-slim

WORKDIR /app

COPY pyproject.toml .
COPY README.md .
COPY src/ src/
RUN pip install --no-cache-dir .

RUN useradd --create-home appuser && mkdir /data && chown appuser:appuser /data
USER appuser

CMD ["celery", "-A", "opendrip.scheduling.app", "worker", "--loglevel=info"]
