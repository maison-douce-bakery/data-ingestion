# Index digest of public.ecr.aws/lambda/python:3.12 (multi-arch: arm64 + amd64).
FROM public.ecr.aws/lambda/python:3.15@sha256:3197cae848f4c79137734c502103966a18bb32620fd5bdabe527ff3eae008f73

# Lambda's filesystem is read-only except /tmp.
ENV HOME=/tmp \
    DLT_DATA_DIR=/tmp/dlt \
    RUNTIME__DLTHUB_TELEMETRY=false

COPY requirements-lambda.txt .
RUN pip install --no-cache-dir -r requirements-lambda.txt

COPY open_meteo ${LAMBDA_TASK_ROOT}/open_meteo

CMD ["open_meteo.handler.handler"]
