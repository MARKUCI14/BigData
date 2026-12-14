FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

# The dashboard needs neither PySpark nor the Kafka client, so only its own
# dependencies are installed.
COPY requirements-dashboard.txt /tmp/requirements-dashboard.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dashboard.txt

COPY src/dashboard /app/dashboard
COPY src/storage /app/storage

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
  CMD python -c "from urllib.request import urlopen; urlopen('http://localhost:8501/_stcore/health', timeout=5)"

ENTRYPOINT ["streamlit", "run", "dashboard/app.py", \
  "--server.port=8501", \
  "--server.address=0.0.0.0", \
  "--server.headless=true"]
