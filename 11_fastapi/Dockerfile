# FastAPI app image. Built and run via docker-compose.yml (behind nginx).
FROM python:3.13-slim

WORKDIR /app

# Install only what the app needs (no pipenv inside the container)
RUN pip install --no-cache-dir "fastapi[standard]" pymongo

COPY main.py .

EXPOSE 8000

# --proxy-headers reads X-Forwarded-* headers set by nginx; --forwarded-allow-ips
# trusts them from any address (safe here: the app is reachable only via nginx)
CMD ["fastapi", "run", "main.py", "--host", "0.0.0.0", "--port", "8000", \
     "--proxy-headers", "--forwarded-allow-ips", "*"]
