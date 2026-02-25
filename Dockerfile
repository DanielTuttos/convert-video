FROM python:3.12-slim

RUN apt-get update && apt-get install -y \
    ffmpeg \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN pip install flask gunicorn --no-cache-dir

RUN mkdir -p /tmp/videoconv/uploads /tmp/videoconv/outputs

WORKDIR /app

COPY app.py .
COPY index.html .

EXPOSE 7860

# 1 worker + gthread: evita el problema de threads bloqueados con múltiples workers
CMD ["gunicorn", "--bind", "0.0.0.0:7860", "--workers", "1", "--worker-class", "gthread", "--threads", "8", "--timeout", "7200", "--keep-alive", "5", "app:app"]
