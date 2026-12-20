FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN useradd --create-home onibus
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
# Extras do pacote, ex.: "[painel]" para a imagem do painel.
ARG EXTRAS=""
RUN pip install ".${EXTRAS}"

COPY dados/exemplo ./dados/exemplo

USER onibus
CMD ["onibus", "--help"]
