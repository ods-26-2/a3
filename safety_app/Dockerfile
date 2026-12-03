FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ffmpeg libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt
# Explicit runtime allowlist; tests, local data and .env are not copied.
COPY main.py theme.py ./
COPY components/ components/
COPY pages/ pages/
COPY services/ services/
# A3 diagnostic scripts and I1 public command client.
COPY scripts/check_integration.py scripts/diagnostico_i2.py scripts/local_env.py scripts/request_i1.py scripts/diagnostico_s2_ver6.py scripts/
RUN mkdir -p /app/data /app/db
EXPOSE 8501
CMD ["streamlit", "run", "main.py", "--server.port=8501", "--server.address=0.0.0.0"]
