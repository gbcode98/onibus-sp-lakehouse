"""Espera uma tabela do lakehouse atender a uma condição (usado no CI).

Uso: python3 scripts/esperar_tabela.py <tabela> "<condição>" [--limite SEGUNDOS]

A condição é uma expressão Python sobre os campos de `onibus resumo --json`,
por exemplo "registros > 0 and snapshots >= 2".
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time


def resumo(tabela: str) -> dict | None:
    comando = ["docker", "compose", "exec", "-T", "bronze", "onibus", "resumo", "--json"]
    resultado = subprocess.run(
        [*comando, "--tabela", tabela], capture_output=True, text=True, check=False
    )
    if resultado.returncode != 0:
        return None
    return json.loads(resultado.stdout)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("tabela")
    parser.add_argument("condicao")
    parser.add_argument("--limite", type=float, default=600)
    args = parser.parse_args()

    fim = time.monotonic() + args.limite
    numeros = None
    while time.monotonic() < fim:
        numeros = resumo(args.tabela)
        if numeros is not None:
            print(json.dumps(numeros, ensure_ascii=False), flush=True)
            if eval(args.condicao, {"__builtins__": {}}, numeros):  # expressão fixa do CI
                print(f"OK: {args.tabela} atende a {args.condicao!r}")
                return 0
        time.sleep(10)
    print(f"{args.tabela} não atendeu a {args.condicao!r} em {args.limite:.0f}s", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
