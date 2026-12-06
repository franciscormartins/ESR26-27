"""Medições do streaming em localhost: atraso por salto, jitter, perdas e fragmentação IP.

    PYTHONPATH=src python3 tests/medicoes_streaming.py [FPS]

Não é um teste unitário (o nome não é apanhado pelo ``unittest discover``).

Parte 1: cadeia S1 - A - B - C com nós overlay reais (TCP e UDP em 127.0.0.x), e um cliente em
A, em B e em C a pedir o mesmo fluxo. Emite o filme do livro (``progex/movie.Mjpeg``, 500 imagens)
uma vez. Como os nós partilham o relógio monotónico, o atraso de cada imagem é a diferença entre a
hora de chegada e o timestamp RTP escrito pelo servidor. Em localhost não há atraso de rede: o que se
mede é o que o próprio programa acrescenta em cada salto (receber, consultar a rota, reenviar).

Parte 2: as imagens do filme têm cerca de 8 KiB e cada uma segue num só datagrama UDP, que o IP parte
em fragmentos de 1480 bytes (MTU 1500). Perdido um fragmento, perde-se a imagem inteira. A conta usa
os tamanhos reais das imagens do ficheiro.

Escreve no fim as tabelas em Markdown.
"""
import logging
import math
import os
import statistics
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RAIZ, "src"))

from ott.forwarding import OverlayForwarder  # noqa: E402
from ott.node import OverlayNode  # noqa: E402
from ott.routing import AnnouncementPublisher, RoutingTable  # noqa: E402
from ott.streaming.client import StreamReceiver  # noqa: E402
from ott.streaming.rtp import RTP_CLOCK  # noqa: E402
from ott.streaming.server import StreamSource  # noqa: E402

logging.disable(logging.CRITICAL)

FILME = os.path.join(RAIZ, "progex", "movie.Mjpeg")
FLUXO = "filme_a"
CADEIA = ["S1", "A", "B", "C"]
IPS = {"S1": "127.0.0.2", "A": "127.0.0.3", "B": "127.0.0.4", "C": "127.0.0.5"}
BASE_TCP = 47900
PORTA_UDP = 47990


def esperar(cond, limite=15.0):
    fim = time.monotonic() + limite
    while time.monotonic() < fim:
        if cond():
            return True
        time.sleep(0.05)
    return False


def percentil(valores, p):
    ordenados = sorted(valores)
    return ordenados[min(len(ordenados) - 1, math.ceil(p / 100 * len(ordenados)) - 1)]


def cadeia(fps):
    nos, tabelas, fwd, atrasos, recetores = {}, {}, {}, {}, {}
    for i, nid in enumerate(CADEIA):
        no = nos[nid] = OverlayNode(nid, IPS[nid], BASE_TCP + i, keepalive=0.5, dead_after=3.0,
                                    retry_interval=0.5)
        tabelas[nid] = RoutingTable().attach(no)
        no.start()
        fwd[nid] = OverlayForwarder(no, tabelas[nid], port=PORTA_UDP, bind=IPS[nid]).start()
    for i, nid in enumerate(CADEIA):
        vizinhos = [CADEIA[j] for j in (i - 1, i + 1) if 0 <= j < len(CADEIA)]
        nos[nid].add_targets({(IPS[v], BASE_TCP + CADEIA.index(v)): v for v in vizinhos})
    if not esperar(lambda: all(len(nos[n].neighbor_ids()) == (1 if n in ("S1", "C") else 2)
                               for n in CADEIA)):
        raise SystemExit("os nós não se ligaram")
    publicador = AnnouncementPublisher(nos["S1"], [FLUXO], interval=0.5,
                                       routing_table=tabelas["S1"]).start()
    for nid in CADEIA[1:]:
        atrasos[nid] = []

        def ao_chegar(imagem, rtp, nid=nid):
            agora = int(time.monotonic() * RTP_CLOCK) & 0xFFFFFFFF
            atrasos[nid].append(((agora - rtp.timestamp) & 0xFFFFFFFF) / RTP_CLOCK)
        recetores[nid] = StreamReceiver("S1", FLUXO, listen=False, on_frame=ao_chegar)
        fwd[nid].set_local_receiver("S1", FLUXO, recetores[nid])
        if not esperar(lambda: tabelas[nid].get("S1", FLUXO) is not None):
            raise SystemExit(f"{nid} não aprendeu a rota")
        tabelas[nid].activate(nos[nid], "S1", FLUXO)
    esperar(lambda: tabelas["S1"].active_destinations("S1", FLUXO) == ("A",))
    esperar(lambda: tabelas["B"].active_destinations("S1", FLUXO) == ("C",))
    fonte = StreamSource("S1", FLUXO, FILME, fwd["S1"].send, fps=fps, loop=False).start()
    fonte.join(600)
    time.sleep(1.0)                          # deixar chegar as últimas imagens
    resultado = {"enviadas": fonte.sent, "recetores": recetores, "atrasos": atrasos,
                 "fwd": {n: (f.received, f.forwarded, f.dropped) for n, f in fwd.items()}}
    publicador.stop()
    for f in fwd.values():
        f.stop()
    for no in nos.values():
        no.stop()
    return resultado


def imagens_do_filme(caminho):
    """Tamanhos (bytes) das imagens do ficheiro MJPEG: 5 dígitos com o tamanho e a imagem."""
    tamanhos = []
    with open(caminho, "rb") as f:
        while True:
            cab = f.read(5)
            if len(cab) < 5:
                return tamanhos
            n = int(cab)
            f.seek(n, 1)
            tamanhos.append(n)


def fragmentos(tamanho_imagem, origem="S1", fluxo=FLUXO, salto="S1"):
    """Fragmentos IP de um datagrama com esta imagem (MTU 1500: 1480 B de dados por fragmento)."""
    cabecalho = 2 + 1 + 1 + len(origem) + 1 + len(fluxo) + 1 + len(salto)
    return math.ceil((8 + cabecalho + 12 + tamanho_imagem) / 1480)       # 8 = cabeçalho UDP


def main(fps):
    print(f"## Parte 1: cadeia S1-A-B-C, filme completo a {fps:g} imagens/s\n")
    r = cadeia(fps)
    print(f"Imagens emitidas pelo S1: {r['enviadas']}\n")
    print("| cliente | saltos | recebidas | perdidas | atraso médio | p95 | máx | jitter (RFC 3550) |")
    print("|---|---|---|---|---|---|---|---|")
    for saltos, nid in enumerate(CADEIA[1:], start=1):
        rec, at = r["recetores"][nid], r["atrasos"][nid]
        if not at:
            print(f"| {nid} | {saltos} | 0 | – | – | – | – | – |")
            continue
        print(f"| {nid} | {saltos} | {rec.stats.received} | {rec.stats.lost} "
              f"| {statistics.mean(at) * 1000:.2f} ms | {percentil(at, 95) * 1000:.2f} ms "
              f"| {max(at) * 1000:.2f} ms | {rec.stats.jitter * 1000:.3f} ms |")
    print("\nPor nó: datagramas recebidos / reenviados / descartados")
    for nid, (rx, tx, dp) in r["fwd"].items():
        print(f"- {nid}: {rx} / {tx} / {dp}")

    print("\n## Parte 2: fragmentação IP do filme (MTU 1500)\n")
    tam = imagens_do_filme(FILME)
    frag = [fragmentos(t) for t in tam]
    print(f"{len(tam)} imagens; tamanho médio {statistics.mean(tam) / 1024:.1f} KiB, "
          f"máximo {max(tam) / 1024:.1f} KiB; fragmentos por imagem: média {statistics.mean(frag):.2f}, "
          f"mínimo {min(frag)}, máximo {max(frag)}.\n")
    print("| perda de pacotes IP | imagens perdidas (previsão) |")
    print("|---|---|")
    for p in (0.005, 0.01, 0.02, 0.05, 0.10):
        perdidas = statistics.mean(1 - (1 - p) ** k for k in frag)
        print(f"| {p:.1%} | {perdidas:.1%} |")


if __name__ == "__main__":
    main(float(sys.argv[1]) if len(sys.argv) > 1 else 20.0)
