FROM bitnamilegacy/spark:3.5

USER root
RUN pip install --no-cache-dir pytest
USER 1001

WORKDIR /app
COPY . /app
