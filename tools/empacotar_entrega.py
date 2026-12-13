#!/usr/bin/env python3
"""Gera os ficheiros da entrega no Blackboard, na pasta `entrega/`:

    ESR-TP2-<TURNO>-<GRUPO>-Codigo.zip   o código (esta pasta, sem lixo)
    ESR-TP2-<TURNO>-<GRUPO>-Rel.pdf      o relatório (docs/relatorio/main.pdf, compilado antes)

Uso:   python3 tools/empacotar_entrega.py --turno PL3 --grupo G3
       make entrega TURNO=PL3 GRUPO=G3          (corre os testes e compila o relatório primeiro)

O que fica de fora do .zip: a pasta .git, caches do Python, os registos de ensaios (`ott-logs/`), a pasta
`entrega/`, o relatório e a restante documentação (docs/), as notas de trabalho e o que só serve para empacotar (ver
SO_LOCAL). Do Makefile saem os alvos que precisam do que não vai no zip. O zip tem uma pasta de topo com o nome do ficheiro, para não se espalhar ao descompactar.
"""
import argparse
import os
import re
import shutil
import sys
import zipfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Pastas que nunca entram, onde quer que estejam.
PASTAS_FORA = {".git", "__pycache__", "entrega", "ott-logs", ".venv", ".idea", ".vscode", ".claude"}
# O relatório é entregue à parte, em PDF; o resto de docs/ são notas e guias nossos.
PASTAS_FORA_CAMINHO = {"docs"}
# Ficheiros (caminhos a partir da raiz) que são só nossos: instruções de trabalho, notas e guião interno.
SO_LOCAL = {
    "tools/empacotar_entrega.py",
    ".gitignore",
}
EXTENSOES_FORA = (".pyc", ".swp", ".aux", ".log", ".out", ".toc", ".fls", ".fdb_latexmk", ".synctex.gz")


def ficheiros():
    """Caminhos relativos (com /) de tudo o que entra no zip."""
    for pasta, subpastas, nomes in os.walk(RAIZ):
        subpastas[:] = sorted(d for d in subpastas if d not in PASTAS_FORA and
                              os.path.relpath(os.path.join(pasta, d), RAIZ).replace(os.sep, "/") not in PASTAS_FORA_CAMINHO)
        for nome in sorted(nomes):
            rel = os.path.relpath(os.path.join(pasta, nome), RAIZ).replace(os.sep, "/")
            if rel in SO_LOCAL or nome.endswith(EXTENSOES_FORA):
                continue
            if nome.endswith(".zip"):
                continue                      # não metemos zips dentro do zip
            yield rel


def makefile_do_zip(texto):
    """O Makefile sem os alvos `relatorio` e `entrega`, que precisam de ficheiros que não vão no zip."""
    fora = ("relatorio", "entrega")
    linhas, saltar = [], False
    for linha in texto.split("\n"):
        if re.match(r"(relatorio|entrega):", linha):
            saltar = True
            continue
        if saltar and linha.startswith("\t"):
            continue
        saltar = False
        if re.match(r'\t@echo "make (relatorio|entrega) ', linha) or "docs/relatorio" in linha or "TURNO" in linha or "GRUPO" in linha:
            continue
        if linha.startswith(".PHONY:"):
            linha = " ".join(p for p in linha.split(" ") if p not in fora)
        linhas.append(linha)
    return "\n".join(linhas)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--turno", default="PLx", help="turno prático, por exemplo PL3")
    p.add_argument("--grupo", default="Gy", help="grupo, por exemplo G3")
    p.add_argument("--sem-relatorio", action="store_true", help="não exige o PDF do relatório")
    args = p.parse_args(argv)
    for valor in (args.turno, args.grupo):
        if not re.fullmatch(r"[A-Za-z0-9]+", valor):
            raise SystemExit(f"valor inválido para o nome do ficheiro: {valor!r}")
    base = f"ESR-TP2-{args.turno}-{args.grupo}"
    destino = os.path.join(RAIZ, "entrega")
    os.makedirs(destino, exist_ok=True)

    zip_path = os.path.join(destino, f"{base}-Codigo.zip")
    n = 0
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for rel in ficheiros():
            if rel == "Makefile":
                with open(os.path.join(RAIZ, rel), encoding="utf-8") as f:
                    z.writestr(f"{base}-Codigo/{rel}", makefile_do_zip(f.read()))
            else:
                z.write(os.path.join(RAIZ, rel), f"{base}-Codigo/{rel}")
            n += 1
    print(f"{zip_path}: {n} ficheiros, {os.path.getsize(zip_path) / 1024:.0f} KiB")

    pdf = os.path.join(RAIZ, "docs", "relatorio", "main.pdf")
    if os.path.exists(pdf):
        shutil.copyfile(pdf, os.path.join(destino, f"{base}-Rel.pdf"))
        print(os.path.join(destino, f"{base}-Rel.pdf"))
    elif not args.sem_relatorio:
        print("aviso: falta docs/relatorio/main.pdf (corre `make relatorio`)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
