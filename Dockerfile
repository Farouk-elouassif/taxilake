FROM python:3.12-slim-bookworm

WORKDIR /app

COPY requirements.txt /app/

RUN apt-get update && apt-get install -y --no-install-recommends \                                           
    openjdk-17-jre-headless \                                                                                
    procps \                                                                                                 
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64


RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/

# Create the directories and grant 777 permissions before switching users,
# so the 'app' user never hits Permission Denied.
RUN mkdir -p /app/logs /app/lakehouse /app/taxidata && chmod -R 777 /app

RUN useradd -m app
USER app

ENTRYPOINT ["python3", "main.py"]