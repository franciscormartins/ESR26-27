#!/usr/bin/env python3
"""Gera o cenário 2 do enunciado (6 nós): topologies/cenario2.{xml,json,plano.json}.

                 C2 ---- O2
                         |  \\
                         |    O1 ---- S1
                         |  /
                 C1 ---- O3

Overlay como na figura do enunciado: S1-O1, O1-{O2,O3}, O2-O3, C2-O2, C1-O3. O underlay tem um router por nó de
infraestrutura (r1..r4) e uma ligação entre routers por cada ligação overlay entre eles, como no cenário 5: cada
ligação overlay tem um único caminho IP e todos os nós chegam ao bootstrapper (S1). Os clientes ficam numa sub-rede
própria no router do seu nó de acesso.

    python3 topologies/gerar_cenario2.py          # reescreve o XML, o JSON e o plano (e aplica o FRR aos routers)
"""
import json
import os
import sys
import xml.etree.ElementTree as ET

import aplicar_frr
from gerar_cenario5 import build

HERE = os.path.dirname(os.path.abspath(__file__))

ROUTERS = {
    "r1": ("S1", (760, 350)), "r2": ("O1", (580, 350)),
    "r3": ("O2", (380, 220)), "r4": ("O3", (380, 480)),
}
HOSTS = {
    "S1": ("r1", (880, 350)), "O1": ("r2", (580, 250)),
    "O2": ("r3", (380, 120)), "O3": ("r4", (380, 580)),
    "C1": ("r4", (160, 480)), "C2": ("r3", (160, 220)),
}
ROUTER_LINKS = [("r1", "r2", 0), ("r2", "r3", 0), ("r2", "r4", 0), ("r3", "r4", 0)]
OVERLAY = [("S1", "O1"), ("O1", "O2"), ("O1", "O3"), ("O2", "O3"), ("C1", "O3"), ("C2", "O2")]
PLAN = {
    "S1": {"serve": True, "publish": ["filme_a"]},
    "O1": {}, "O2": {}, "O3": {},
    "C1": {"subscribe": ["S1:filme_a"]},
    "C2": {"subscribe": ["S1:filme_a"]},
}
ORDER = ["S1", "O1", "O2", "O3", "C1", "C2"]


def overlay_json(ifaces):
    neighbors = {n: set() for n in ORDER}
    for a, b in OVERLAY:
        neighbors[a].add(b)
        neighbors[b].add(a)
    return {
        "_comment": ("Cenário 2 do enunciado: S1, três intermédios (O1 ligado ao S1; O2 e O3 ligados a O1 e entre si) "
                     "e dois clientes (C2 no O2, C1 no O3). O id overlay é igual ao nome do nó no CORE. "
                     "Gerado por topologies/gerar_cenario2.py."),
        "nodes": {n: {"host": ifaces[n][0][1], "core": n, "neighbors": sorted(neighbors[n])} for n in ORDER},
    }


def write_json(path, data):
    with open(path, "w") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")


def main():
    root, ifaces = build(ROUTERS, HOSTS, ROUTER_LINKS, ORDER, scenario=2)
    xml_path = os.path.join(HERE, "cenario2.xml")
    tree = ET.ElementTree(root)
    ET.indent(tree, space="  ")
    tree.write(xml_path, encoding="UTF-8", xml_declaration=True)
    aplicar_frr.main(xml_path)
    write_json(os.path.join(HERE, "cenario2.json"), overlay_json(ifaces))
    write_json(os.path.join(HERE, "cenario2.plano.json"),
               {"_comment": "Plano do cenário 2 (gerado por gerar_cenario2.py): o que corre em cada nó.",
                "xml": "cenario2.xml", "overlay": "cenario2.json", "bootstrap": "S1", "nodes": PLAN})
    for router in ROUTERS:
        print(router, ROUTERS[router][0], ", ".join(f"{i}->{peer}" for i, _ip, peer in ifaces[router]))
    for host in ORDER:
        print(host, ifaces[host][0][1])


if __name__ == "__main__":
    sys.exit(main())
