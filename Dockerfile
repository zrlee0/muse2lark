FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg tini \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
COPY web ./web
RUN pip install --no-cache-dir . lark-oapi
ENV MUSE2LARK_HOST=0.0.0.0 MUSE2LARK_PORT=18610 MUSE2LARK_DATA_DIR=/app/data
VOLUME ["/app/data"]
EXPOSE 18610
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["muse2lark", "serve"]
