#!/usr/bin/env python3
"""Mostra por onde vai, na rede de suporte, cada ligação do overlay de um cenário.

As ligações overlay são conexões TCP/UDP entre os IPs dos nós; quem decide os routers por onde
passam é o OSPF. Quando há dois caminhos com o mesmo custo o kernel reparte as ligações pelos dois
(ECMP) e o caminho que cada ligação usa deixa de ser previsível: duas execuções do mesmo cenário
podem mostrar árvores diferentes e o RTT medido de uma ligação depende do caminho que calhou.

Este programa lê o XML do CORE (ligações, atrasos de base e o `ip ospf cost` que está no
frr.conf de cada router), calcula os caminhos de menor custo entre os IPs de cada par de nós
vizinhos do overlay e assinala os empates. Serve para desenhar os cenários de modo a que cada
ligação tenha um único caminho.

Uso:   python3 topologies/caminhos_ip.py cenario3
       python3 topologies/caminhos_ip.py topologies/cenario5.xml

Modelo (o mesmo do OSPF em ligações ponto-a-ponto): cada interface tem um custo (10 se nada for
dito); chegar a um IP custa a distância até um dos routers dessa sub-rede mais o custo da interface
desse router nessa sub-rede. Se o IP é de uma interface do router A mas a sub-rede também tem o
router B (ligação entre dois routers), o pacote pode sair em qualquer dos dois: é por isso que dois
nós overlay no mesmo /24 de uma ligação router-router dão empates.
"""
import heapq
import ipaddress
import json
import os
import re
import sys
import xml.etree.ElementTree as ET   # só lê os XML do próprio repositório (não há entrada de terceiros)

CUSTO_POR_OMISSAO = 10


class Cenario:
    def __init__(self, xml_path, json_path):
        raiz = ET.parse(xml_path).getroot()
        self.nome = {}                       # id -> nome
        self.tipo = {}                       # nome -> router | host | switch
        for d in raiz.find("devices"):
            self.nome[d.get("id")] = d.get("name")
            self.tipo[d.get("name")] = "router" if d.get("type") == "router" else "host"
        redes = raiz.find("networks")
        for n in (redes if redes is not None else []):
            self.nome[n.get("id")] = n.get("name")
            self.tipo[n.get("name")] = "switch"
        self.routers = sorted(n for n, t in self.tipo.items() if t == "router")
        self.custos = self._custos_ospf(raiz)
        self.sub_redes = {}                  # rede -> {router: nome da interface}
        self.ligacoes = {}                   # frozenset(router, router) -> (atraso us, rede)
        self._ler_ligacoes(raiz)
        self.vizinhos = {r: {} for r in self.routers}
        for par, (atraso, rede) in self.ligacoes.items():
            a, b = sorted(par)
            self.vizinhos[a][b] = self.custo_da_interface(a, rede)
            self.vizinhos[b][a] = self.custo_da_interface(b, rede)
        with open(json_path) as f:
            self.overlay = json.load(f)["nodes"]
        self.dist = {r: self._dijkstra(r) for r in self.routers}

    # -- leitura do XML ---------------------------------------------------------------------
    def _custos_ospf(self, raiz):
        """{router: {interface: custo}} lido das linhas `ip ospf cost` do frr.conf de cada router."""
        custos = {}
        cfg = raiz.find("service_configurations")
        if cfg is None:
            return custos
        for serv in cfg:
            router = self.nome.get(serv.get("node"))
            for tpl in serv.iter("template"):
                if not tpl.get("name", "").endswith("frr.conf"):
                    continue
                atual = None
                for linha in (tpl.text or "").splitlines():
                    m = re.match(r"interface (\S+)", linha)
                    if m:
                        atual = m.group(1)
                    m = re.match(r"\s+ip ospf cost (\d+)", linha)
                    if m and atual:
                        custos.setdefault(router, {})[atual] = int(m.group(1))
        return custos

    def _ler_ligacoes(self, raiz):
        for lig in raiz.find("links"):
            pontas = []
            for no, tag in (("node1", "iface1"), ("node2", "iface2")):
                iface = lig.find(tag)
                pontas.append((self.nome[lig.get(no)], iface))
            ip = next((i for _, i in pontas if i is not None and i.get("ip4")), None)
            if ip is None:
                continue
            rede = ipaddress.ip_interface(f"{ip.get('ip4')}/{ip.get('ip4_mask')}").network
            for no, iface in pontas:
                if self.tipo[no] == "router" and iface is not None:
                    self.sub_redes.setdefault(rede, {})[no] = iface.get("name")
            rs = [no for no, _ in pontas if self.tipo[no] == "router"]
            if len(rs) == 2:
                opcoes = lig.find("options")
                atraso = int(opcoes.get("delay") or 0) if opcoes is not None else 0
                self.ligacoes[frozenset(rs)] = (atraso, rede)

    def custo_da_interface(self, router, rede):
        iface = self.sub_redes[rede][router]
        return self.custos.get(router, {}).get(iface, CUSTO_POR_OMISSAO)

    # -- caminhos -----------------------------------------------------------------------------
    def _dijkstra(self, origem):
        dist, fila = {origem: 0}, [(0, origem)]
        while fila:
            d, u = heapq.heappop(fila)
            if d > dist[u]:
                continue
            for v, c in self.vizinhos[u].items():
                if d + c < dist.get(v, 1 << 30):
                    dist[v] = d + c
                    heapq.heappush(fila, (d + c, v))
        return dist

    def _caminhos(self, s, t):
        """Todos os caminhos de menor custo do router s ao router t."""
        saida = []

        def rec(p):
            u = p[-1]
            if u == t:
                saida.append(p)
                return
            for v, c in self.vizinhos[u].items():
                if v not in p and self.dist[s][u] + c == self.dist[s][v] \
                        and self.dist[v][t] == self.dist[u][t] - c:
                    rec(p + [v])
        rec([s])
        return saida

    def _rede_de(self, no):
        ip = ipaddress.ip_address(self.overlay[no]["host"])
        for rede, routers in self.sub_redes.items():
            if ip in rede:
                return rede
        raise ValueError(f"{no}: o IP {ip} não está em nenhuma sub-rede do XML")

    def _router_de(self, no):
        core = self.overlay[no].get("core")        # só os cenários que põem nós em routers o têm
        if core in self.routers:
            return core
        return sorted(self.sub_redes[self._rede_de(no)])[0]       # o gateway do host

    def caminhos(self, a, b):
        """Caminhos IP de `a` para `b`: lista de (routers percorridos, atraso de base em ms)."""
        origem = self._router_de(a)
        rede = self._rede_de(b)
        ancoras = self.sub_redes[rede]
        custo = {r: self.dist[origem].get(r, 1 << 30) + self.custo_da_interface(r, rede)
                 for r in ancoras}
        melhor = min(custo.values())
        saidas = [r for r in ancoras if custo[r] == melhor]
        resultado = []
        for r in saidas:
            for p in self._caminhos(origem, r):
                resultado.append((p, self._atraso(p, self._router_de(b))))
        return resultado

    def _atraso(self, caminho, router_destino):
        total = sum(self.ligacoes[frozenset(par)][0] for par in zip(caminho, caminho[1:]))
        if router_destino != caminho[-1] and router_destino in self.routers \
                and frozenset((caminho[-1], router_destino)) in self.ligacoes:
            total += self.ligacoes[frozenset((caminho[-1], router_destino))][0]
        return total / 1000.0

    def ligacoes_overlay(self):
        pares = set()
        for a, info in self.overlay.items():
            for b in info["neighbors"]:
                pares.add(tuple(sorted((a, b))))
        return sorted(pares)


def abrir(argumento):
    """Aceita `cenario3`, `topologies/cenario3.xml` ou o caminho de um .xml/.json."""
    base = os.path.splitext(argumento)[0]
    pasta = os.path.dirname(os.path.abspath(__file__))
    if not os.path.exists(base + ".xml"):
        base = os.path.join(pasta, os.path.basename(base))
    return Cenario(base + ".xml", base + ".json")


def empates(cenario):
    """Pares (a, b) cuja ligação overlay tem mais do que um caminho IP de custo igual."""
    ruins = []
    for a, b in cenario.ligacoes_overlay():
        for s, d in ((a, b), (b, a)):
            if len(cenario.caminhos(s, d)) != 1:
                ruins.append((s, d))
    return ruins


def main(argv):
    if len(argv) != 2:
        raise SystemExit(__doc__)
    c = abrir(argv[1])
    if not c.routers:
        print("Este cenário não tem routers (só ligações diretas): cada ligação overlay tem um caminho.")
        return 0
    for a, b in c.ligacoes_overlay():
        for s, d in ((a, b), (b, a)):
            cams = c.caminhos(s, d)
            texto = "  |  ".join(">".join(p) + (f" ({atraso:g} ms)" if atraso else "") for p, atraso in cams)
            print(f"{s:>4} > {d:<4} {texto}" + ("   <-- EMPATE (ECMP)" if len(cams) != 1 else ""))
    n = len(empates(c))
    print(f"\n{n} sentido(s) com mais do que um caminho de custo igual." if n else
          "\nTodas as ligações overlay têm um único caminho IP.")
    return 1 if n else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
