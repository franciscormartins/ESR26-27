"""Relatórios do recetor (``RECEIVER_REPORT``, D46; opcional).

Inspirado nos *receiver reports* do RTCP (RFC 3550), mas enviado como mensagem
de controlo do overlay, salto a salto, no sentido contrário ao do vídeo:

* o cliente (``ReceiverReporter``) envia periodicamente um relatório por fluxo
  recebido ao seu vizinho de montante;
* cada nó (``ReportRelay``) só o aceita de um vizinho que esteja nos destinos
  ativos da rota, soma um salto e reenvia-o ao seu montante;
* a origem do fluxo guarda o último relatório por ``(fluxo, cliente)``.

Todas as contagens de um relatório são da emissão atual (SSRC): ``lost``,
``highest_seq`` (por pacote), ``frames``, ``frames_lost`` e ``recovered`` (por
imagem) recomeçam quando o servidor reinicia; ``fraction_lost`` refere-se só ao
intervalo desde o relatório anterior.

Como o ``ROUTE_TEST``, segue a tabela de rotas mas nunca a altera: usa só
``upstream_of`` e ``active_destinations``. Não há confirmação nem retransmissão:
o relatório seguinte substitui o que se perder.
"""
import contextlib
import logging
import threading
import time
from collections import OrderedDict

from .protocol import MAX_PATH, OPTIONAL, REQUIRED, MsgType, make_msg

log = logging.getLogger("ott.feedback")

# só estes campos são guardados e reenviados
FIELDS = tuple(REQUIRED[MsgType.RECEIVER_REPORT]) + tuple(OPTIONAL[MsgType.RECEIVER_REPORT])

MAX_REPORTS = 256   # pares (fluxo, cliente) guardados na origem
MAX_AGE = 300.0     # s: um relatório mais antigo é esquecido (o cliente saiu)


class ReportRelay:
    """Reenvia (nos nós intermédios) e guarda (na origem) os ``RECEIVER_REPORT``.

    ``attach()`` regista o handler; ``latest()`` devolve os relatórios guardados.
    Quando há mais de ``max_reports`` pares, esquece o atualizado há mais tempo, e
    ``latest()`` esquece os com mais de ``MAX_AGE`` segundos.
    """
    def __init__(self, node, routing_table, max_reports=MAX_REPORTS):
        self.node = node
        self.table = routing_table
        self.max_reports = max_reports
        self.dropped = 0              # recusados (fora da rota, sem montante, saltos a mais)
        self._latest = OrderedDict()  # (flow, client) -> campos + "t"
        self._lock = threading.Lock()

    def attach(self):
        self.node.register_handler(
            MsgType.RECEIVER_REPORT,
            lambda node, neighbor, msg: self.handle(node, neighbor, msg))
        return self

    def handle(self, node, neighbor, msg):
        data = msg["data"]
        origin, flow = data["server_id"], data["flow"]
        if neighbor not in self.table.active_destinations(origin, flow):
            self._drop(data, neighbor, "não é um destino ativo da rota")
            return
        report = {name: data[name] for name in FIELDS if name in data}
        report["hops"] += 1
        if report["hops"] >= MAX_PATH:
            self._drop(data, neighbor, "saltos a mais")
            return
        if origin == node.id:
            self._store(report)
            return
        upstream = self.table.upstream_of(origin, flow)
        if upstream is None or upstream == neighbor:
            self._drop(data, neighbor, "sem caminho para o montante")
            return
        node.send(upstream, make_msg(MsgType.RECEIVER_REPORT, node.id, **report))

    def latest(self):
        """Cópia de ``{(flow, client): campos do relatório + "t"}``.

        ``t`` é o instante de receção no relógio monotónico (``time.monotonic()``).
        """
        oldest = time.monotonic() - MAX_AGE
        with self._lock:
            for key in [k for k, r in self._latest.items() if r["t"] < oldest]:
                del self._latest[key]
            return {key: dict(report) for key, report in self._latest.items()}

    def _store(self, report):
        key = report["flow"], report["client"]
        report["t"] = time.monotonic()
        with self._lock:
            self._latest[key] = report
            self._latest.move_to_end(key)
            while len(self._latest) > self.max_reports:
                self._latest.popitem(last=False)
        log.debug("RECEIVER_REPORT %s:%s de %s: perdas %.1f%%, jitter %.2f ms",
                  report["server_id"], report["flow"], report["client"],
                  report["fraction_lost"] * 100, report["jitter"] * 1000)

    def _drop(self, data, neighbor, reason):
        with self._lock:
            self.dropped += 1
        log.debug("RECEIVER_REPORT %s:%s de %s (via %s) descartado: %s",
                  data["server_id"], data["flow"], data["client"], neighbor, reason)


class ReceiverReporter:
    """Envia os relatórios dos recetores locais de um cliente.

    ``receivers`` é um dict ``{(servidor, fluxo): recetor}`` ou uma função que o
    devolve. O servidor e o fluxo são lidos do próprio recetor (``origin`` e
    ``flow``), e as contagens de ``recetor.stats``.

    ``report_once()`` envia um relatório por fluxo; ``start()`` repete-o de
    ``interval`` em ``interval`` segundos em background e ``stop()`` termina
    essa thread.
    """
    def __init__(self, node, routing_table, receivers, interval=5.0, client_id=None):
        if not interval or interval <= 0:
            raise ValueError("interval tem de ser maior que zero")
        self.node = node
        self.table = routing_table
        self.receivers = receivers
        self.interval = interval
        self.client_id = client_id or node.id
        # (servidor, fluxo) -> (ssrc, esperados, recebidos) no último relatório enviado
        self._previous = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None

    def report_once(self):
        """Envia os relatórios pendentes; devolve quantos foram enviados.

        Salta os fluxos ainda sem pacotes ou sem montante.
        """
        receivers = self.receivers() if callable(self.receivers) else self.receivers
        sent = 0
        with self._lock:
            current = set()
            for receiver in list(receivers.values()):
                key = receiver.origin, receiver.flow
                current.add(key)
                try:
                    sent += self._report(key, receiver.stats)
                except Exception:   # um fluxo com erro não impede os restantes
                    log.exception("falha ao enviar o relatório de %s:%s", *key)
            for key in self._previous.keys() - current:
                del self._previous[key]
        return sent

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()

        def run():
            while not self._stop.wait(self.interval):
                try:
                    self.report_once()
                except Exception:   # um erro não pára os relatórios seguintes
                    log.exception("falha ao enviar os relatórios do recetor")
        self._thread = threading.Thread(target=run, name="ott-feedback", daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=2.0)

    def _report(self, key, stats):
        origin, flow = key
        # as contagens são lidas juntas, para não misturar duas emissões
        with getattr(stats, "lock", None) or contextlib.nullcontext():
            ssrc = stats.ssrc
            if ssrc is not None:
                expected, received, highest_seq = stats.rr_snapshot()
                frames, frames_lost, recovered = stats.rr_frames()
                jitter = stats.jitter
        if origin is None or ssrc is None:
            return 0
        upstream = self.table.upstream_of(origin, flow)
        if upstream is None:
            return 0
        previous_ssrc, previous_expected, previous_received = self._previous.get(key, (None, 0, 0))
        if previous_ssrc != ssrc:     # emissão nova: as contagens recomeçaram
            previous_expected = previous_received = 0
        interval_expected = expected - previous_expected
        interval_lost = interval_expected - (received - previous_received)
        fraction = (min(1.0, max(0, interval_lost) / interval_expected)
                    if interval_expected > 0 else 0.0)
        msg = make_msg(MsgType.RECEIVER_REPORT, self.node.id,
                       server_id=origin, flow=flow, client=self.client_id,
                       ssrc=ssrc, fraction_lost=fraction,
                       lost=max(0, expected - received), highest_seq=highest_seq,
                       jitter=jitter, hops=0, frames=frames,
                       frames_lost=frames_lost, recovered=recovered)
        if not self.node.send(upstream, msg):
            return 0                  # o intervalo seguinte cobre também este
        self._previous[key] = ssrc, expected, received
        return 1
