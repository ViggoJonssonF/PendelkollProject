# Spark + our Python dependencies in one image, so nobody has to install Java.
# Spark 3.5 matches the Spark version on Amazon EMR 7.
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements-spark.txt .
RUN pip install --no-cache-dir -r requirements-spark.txt

ENV PYTHONPATH=/app
CMD ["python", "-m", "unittest", "discover", "-s", "tests"]
