FROM python:3.11-slim

WORKDIR /app

# Build context = repo root. Build command:
#   docker build -t people-refresh -f people-refresh/Dockerfile .
COPY people-refresh/requirements.txt .
COPY people-refresh/main.py .
COPY people-refresh/src/ ./src/

RUN pip install --upgrade pip --no-cache-dir && \
    pip install --no-cache-dir -r requirements.txt

CMD ["python", "main.py"]
