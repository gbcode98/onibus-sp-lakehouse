FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN useradd --create-home onibus
WORKDIR /app

# Extras do pacote, ex.: "[painel]" para a imagem do painel.
ARG EXTRAS=""
# Dependências antes do código: mudar src/ não refaz a camada do pip.
COPY pyproject.toml README.md docker/dependencias.py ./
RUN python dependencias.py pyproject.toml "${EXTRAS}" > /tmp/requisitos.txt \
    && pip install -r /tmp/requisitos.txt && rm dependencias.py /tmp/requisitos.txt
COPY src ./src
RUN pip install --no-deps ".${EXTRAS}"

COPY dados/exemplo ./dados/exemplo

USER onibus
CMD ["onibus", "--help"]
