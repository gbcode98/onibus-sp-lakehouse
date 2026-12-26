# Dagster (webserver e daemon) com o projeto dbt já compilado no manifest.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/home \
    DBT_PROJECT_DIR=/app/dbt \
    DBT_PROFILES_DIR=/app/dbt \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
# Os mesmos valores do compose: com o perfil igual ao do build, o dbt aproveita o
# parse incremental (partial_parse) em vez de reler o projeto a cada execução.
ENV TRINO_HOST=trino \
    TRINO_PORT=8080

RUN useradd --create-home dagster
WORKDIR /app

# Dependências antes do código: mudar src/ não refaz a camada do pip.
COPY pyproject.toml README.md docker/dependencias.py ./
RUN python dependencias.py pyproject.toml "[dagster]" > /tmp/requisitos.txt \
    && pip install -r /tmp/requisitos.txt && rm dependencias.py /tmp/requisitos.txt
COPY src ./src
RUN pip install --no-deps ".[dagster]"

COPY dbt ./dbt
COPY docker/dagster.yaml ${DAGSTER_HOME}/dagster.yaml
# O manifest sai no build: o Dagster lê o grafo do dbt sem rodar `dbt parse` a cada subida.
# storage/ existe na imagem para o volume nascer com o dono certo.
RUN cd dbt && dbt parse \
    && mkdir -p ${DAGSTER_HOME}/storage \
    && chown -R dagster:dagster /app/dbt ${DAGSTER_HOME}

USER dagster
EXPOSE 3000
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "onibus.orquestracao"]
