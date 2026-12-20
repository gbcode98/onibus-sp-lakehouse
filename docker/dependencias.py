"""Lista as dependências do pyproject.toml (e dos extras pedidos) num requirements.

As imagens instalam as dependências antes de copiar o código: mudar uma linha em src/
não refaz a camada do pip, só a do pacote (`pip install --no-deps`).

Uso: python dependencias.py pyproject.toml "[painel]" > requisitos.txt
"""

import sys
import tomllib

with open(sys.argv[1], "rb") as arquivo:
    projeto = tomllib.load(arquivo)["project"]

extras = (
    [e.strip() for e in sys.argv[2].strip("[]").split(",") if e.strip()]
    if len(sys.argv) > 2
    else []
)
dependencias = list(projeto["dependencies"])
for extra in extras:
    dependencias += projeto["optional-dependencies"][extra]
print("\n".join(dependencias))
