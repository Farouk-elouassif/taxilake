
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt /app/

RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/etl

RUN useradd app
USER app

CMD ["python3", "etl/main.py"]