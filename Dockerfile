# Index digest of public.ecr.aws/lambda/python:3.12 (multi-arch: arm64 + amd64).
FROM public.ecr.aws/lambda/python:3.12@sha256:457df6a125b2a31ccda8c5d1604a1a8918c8123d8a7dae419a3bb9e2d9ed8a7f

# Lambda's filesystem is read-only except /tmp.
ENV HOME=/tmp \
    DLT_DATA_DIR=/tmp/dlt \
    RUNTIME__DLTHUB_TELEMETRY=false

COPY requirements-lambda.txt .
RUN pip install --no-cache-dir -r requirements-lambda.txt

COPY open_meteo ${LAMBDA_TASK_ROOT}/open_meteo

CMD ["open_meteo.handler.handler"]
