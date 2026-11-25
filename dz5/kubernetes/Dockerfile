FROM python:3.12.12-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ ./
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "/app/app.py"]
