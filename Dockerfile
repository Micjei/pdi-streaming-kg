FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/ pipeline/

# The concrete service is selected by `command` in docker-compose.yml
CMD ["python", "-m", "pipeline.loader"]
