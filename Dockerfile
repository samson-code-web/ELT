FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /home/ubuntu/ELT

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py dump_in_aws_s3_bucket.py extract_data.py set_up_snowflake.py test_extract_data.py prefect.yaml ./

COPY elt_project/ ./elt_project/

RUN addgroup --gid 1000 eltgroup \
    && adduser --uid 1000 --home /home/samson --ingroup eltgroup --disabled-password --gecos "" samson \
    && mkdir -p /home/samson \
    && chown -R samson:eltgroup /home/samson /home/ubuntu/ELT

USER samson
