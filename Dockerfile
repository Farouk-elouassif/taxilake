FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt /app/

RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/

# Create the directories and grant 777 permissions before switching users,
# so the 'app' user never hits Permission Denied.
RUN mkdir -p /app/logs /app/lakehouse /app/taxidata && chmod -R 777 /app

RUN useradd -m app
USER app

ENTRYPOINT ["python3", "main.py"]