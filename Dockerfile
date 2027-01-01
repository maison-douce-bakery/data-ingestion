# Index digest of public.ecr.aws/lambda/python:3.12 (multi-arch: arm64 + amd64).
FROM public.ecr.aws/lambda/python:3.12@sha256:ac81fb445707cc12a7779355c6665683dbe1b52df528b67d87965cce11726fc1

# Lambda's filesystem is read-only except /tmp.
ENV HOME=/tmp \
    DLT_DATA_DIR=/tmp/dlt \
    RUNTIME__DLTHUB_TELEMETRY=false

COPY requirements-lambda.txt .
RUN pip install --no-cache-dir -r requirements-lambda.txt

COPY open_meteo ${LAMBDA_TASK_ROOT}/open_meteo

CMD ["open_meteo.handler.handler"]
