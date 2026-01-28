# ============================================================================
# Multi-stage Dockerfile for ETL Pipeline
# ============================================================================
FROM python:3.11-slim as base

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    AIRFLOW_VERSION=2.7.3 \
    AIRFLOW_HOME=/opt/airflow

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    gnupg \
    && rm -rf /var/lib/apt/lists/*

# ============================================================================
# Stage 1: Dependencies
# ============================================================================
FROM base AS dependencies

WORKDIR /app

# Copy requirements first for better caching
COPY requirements.txt .

# Install Python dependencies
RUN pip install --upgrade pip && \
    pip install -r requirements.txt

# ============================================================================
# Stage 2: Production
# ============================================================================
FROM base AS production

WORKDIR /app

# Copy installed packages from dependencies stage
COPY --from=dependencies /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY --from=dependencies /usr/local/bin /usr/local/bin

# Copy application code
COPY dags /app/dags
COPY scripts /app/scripts
COPY sql /app/sql
COPY data /app/data

# Create necessary directories
RUN mkdir -p /app/airflow/{dags,logs,plugins} && \
    mkdir -p /app/data/{raw,processed}

# Set up Airflow
RUN airflow db init && \
    airflow users create \
        --username admin \
        --password admin \
        --role Admin \
        --email admin@example.com

# Expose Airflow webserver port
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=30s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Run command
CMD ["airflow", "webserver"]

# ============================================================================
# Stage 3: Development
# ============================================================================
FROM base AS development

WORKDIR /app

# Install development dependencies
RUN pip install --upgrade pip && \
    pip install pytest pytest-cov black flake8 mypy ipython jupyter

# Copy application code
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY dags /app/dags
COPY scripts /app/scripts
COPY sql /app/sql
COPY tests /app/tests
COPY data /app/data

# Create directories
RUN mkdir -p /app/airflow/{dags,logs,plugins} && \
    mkdir -p /app/data/{raw,processed}

# Set Python path
ENV PYTHONPATH=/app:$PYTHONPATH

# Default to development mode
CMD ["python", "-m", "pytest", "tests/", "-v"]
