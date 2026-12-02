FROM mcr.microsoft.com/playwright/python:v1.49.1-jammy

# Playwright base image already contains Chromium + all system deps,
# so no `playwright install` needed at build time (faster builds).

ENV PYTHONUNBUFFERED=1 \
    PORT=8000 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ezmaker_scraper_api.py .

# non-root user for security
RUN useradd -m appuser && chown -R appuser /app
USER appuser

EXPOSE 8000

CMD ["sh", "-c", "uvicorn ezmaker_scraper_api:app --host 0.0.0.0 --port ${PORT}"]
