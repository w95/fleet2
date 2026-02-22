FROM python:3.11-slim

WORKDIR /app

# Copy pre-installed packages
COPY .pip-packages/ /usr/local/lib/python3.11/site-packages/
COPY .pip-packages/bin/* /usr/local/bin/

# Copy application code
COPY backend/ .

# Copy pre-built frontend
COPY frontend/dist/ ./static/

EXPOSE 8080

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
