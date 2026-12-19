FROM python:3.12-slim

ENV PIP_NO_CACHE_DIR=1 \
    DBT_PROFILES_DIR=/app/dbt \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

RUN pip install "dbt-trino==1.12.0" \
    && useradd --create-home dbt \
    && mkdir -p /app/dbt && chown dbt:dbt /app/dbt
WORKDIR /app/dbt
COPY --chown=dbt:dbt dbt ./

USER dbt
ENTRYPOINT ["dbt"]
CMD ["build"]
