FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tzdata && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir fastapi==0.115.6 uvicorn==0.34.0 httpx==0.28.1 pypdf==5.1.0 opencc-python-reimplemented==0.1.7
WORKDIR /app
COPY *.py .
CMD ["uvicorn", "bot:app", "--host", "0.0.0.0", "--port", "8090"]
