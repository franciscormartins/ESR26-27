"""Medições do streaming em localhost: atraso por salto, jitter, perdas e fragmentação IP.

    PYTHONPATH=src python3 tests/medicoes_streaming.py [FPS] [--fragment [N]] [--fec]

Não é um teste unitário (o nome não é apanhado pelo ``unittest discover``).

Parte 1: cadeia S1 - A - B - C com nós overlay reais (TCP e UDP em 127.0.0.x), e um cliente em
A, em B e em C a pedir o mesmo fluxo. Emite o filme do livro (``progex/movie.Mjpeg``, 500 imagens)
uma vez. Como os nós partilham o relógio monotónico, o atraso de cada imagem é a diferença entre a
hora de chegada e o timestamp RTP escrito pelo servidor. Em localhost não há atraso de rede: o que se
mede é o que o próprio programa acrescenta em cada salto (receber, consultar a rota, reenviar).
Com ``--fragment``/``--fec`` o S1 parte cada imagem em vários pacotes (com paridade) e a parte 1 mede
esse modo.

Parte 2: as imagens do filme têm cerca de 8 KiB e cada uma segue num só datagrama UDP, que o IP parte
em fragmentos de 1480 bytes (MTU 1500). Perdido um fragmento, perde-se a imagem inteira. A conta usa
os tamanhos reais das imagens do ficheiro. Acrescenta a mesma previsão para a fragmentação na
aplicação, sem e com FEC (as contas são as de ``tools/medir_extras.py``).

Escreve no fim as tabelas em Markdown.
"""
import argparse
import importlib.util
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


def medir_extras():
    """O módulo ``tools/medir_extras.py`` (``tools`` não é um pacote): as previsões de perdas vêm de lá."""
    spec = importlib.util.spec_from_file_location("medir_extras", os.path.join(RAIZ, "tools", "medir_extras.py"))
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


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


def cadeia(fps, frag_size=0, fec=False):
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
    fonte = StreamSource("S1", FLUXO, FILME, fwd["S1"].send, fps=fps, loop=False,
                         frag_size=frag_size, fec=fec).start()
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


def main(fps, frag_size=0, fec=False):
    modo = "um datagrama por imagem" if not (frag_size or fec) else "fragmentado" + (" com FEC" if fec else "")
    print(f"## Parte 1: cadeia S1-A-B-C, filme completo a {fps:g} imagens/s ({modo})\n")
    r = cadeia(fps, frag_size, fec)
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

    print("\n## Parte 2: perdas de imagens do filme (MTU 1500)\n")
    extras = medir_extras()
    k, n = extras.packet_counts(extras.movie_frames(FILME), flow=FLUXO, size=frag_size or extras.DEFAULT_FRAG_SIZE)
    print(f"{len(k)} imagens; fragmentos IP por datagrama: média {statistics.mean(k):.2f}, mínimo {min(k)}, "
          f"máximo {max(k)}; fragmentos RTP por imagem: média {statistics.mean(n):.2f}.\n")
    print("| perda de pacotes IP | imagem inteira num datagrama (previsão) | fragment | fragment+fec |")
    print("|---|---|---|---|")
    for p in (0.005, 0.01, 0.02, 0.05, 0.10):
        t = extras.theory(k, n, p)
        print(f"| {p:.1%} | {t['base']:.1%} | {t['fragment']:.1%} | {t['fragment+fec']:.1%} |")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="medições do streaming em localhost")
    ap.add_argument("fps", nargs="?", type=float, default=20.0)
    ap.add_argument("--fragment", nargs="?", type=int, default=0, const=1400, metavar="N")
    ap.add_argument("--fec", action="store_true")
    args = ap.parse_args()
    main(args.fps, args.fragment, args.fec)
