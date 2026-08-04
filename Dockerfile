# import the base image (python slim 13)
# set the wrking directory
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt /app/

RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/

RUN useradd app
USER app

CMD ["python3", "main.py"]