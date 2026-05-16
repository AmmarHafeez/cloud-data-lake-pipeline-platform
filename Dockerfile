FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt pyproject.toml README.md ./
COPY src ./src

RUN python -m pip install --no-cache-dir -r requirements.txt

ENV PYTHONPATH=/app/src

CMD ["python", "-m", "cloud_data_lake_pipeline.cli.run_pipeline", "--lake-root", "data/lake", "--reports-dir", "reports/metrics"]
