FROM mcr.microsoft.com/playwright/python:v1.49.1-jammy

ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ezmaker_scraper_api.py .

RUN useradd -m appuser && mkdir -p /app/results /app/uploads && chown -R appuser /app
USER appuser

EXPOSE 10000
CMD ["sh", "-c", "uvicorn ezmaker_scraper_api:app --host 0.0.0.0 --port ${PORT}"]
