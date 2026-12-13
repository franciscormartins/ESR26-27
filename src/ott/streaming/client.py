"""Cliente de streaming: recebe os pacotes de um fluxo e mostra o vídeo.

Baseado em ``ClienteGUI.py`` (código de apoio do livro), com estas diferenças:
  * nunca desiste por falta de pacotes: o timeout do socket serve só para
    poder parar a thread; o exemplo fechava o socket ao fim de 0,5 s sem dados
    (e por isso tinha de arrancar depois do servidor);
  * só aceita o fluxo pedido (origem, fluxo) e ignora outros pacotes;
  * mede o que acontece na rede: recebidos, perdidos (buracos na sequência),
    atrasados/duplicados descartados e jitter (RFC 3550);
  * aceita imagens inteiras (PT 26) ou fragmentadas, com ou sem paridade
    (PT 96/97, D44), e conta as estatísticas por imagem e por pacote;
  * opcionalmente, mostra cada imagem no seu instante de playout (``--playout``,
    D45) em vez de logo que chega;
  * se a emissão mudar (outro SSRC, p.ex. o servidor reiniciou), recomeça a
    contagem da sequência em vez de descartar os pacotes como "atrasados";
  * mostra a imagem diretamente da memória (o exemplo gravava cada imagem em
    ``cache-*.jpg`` no disco).

Uso isolado (sem overlay):

    PYTHONPATH=src python3 -m ott.streaming.client --port 6000 --origin S1 --flow filme_a
    (acrescentar --no-gui para só ver as estatísticas; --playout adaptive|MS
    liga o buffer de playout)
"""
import argparse
import logging
import math
import os
import socket
import threading
import time

from .fragment import PT_FEC, PT_FRAG, FrameAssembler
from .playout import PlayoutBuffer
from .rtp import RTP_CLOCK, PacketError, RtpPacket, seq_newer, unpack_data
from .server import DATA_PORT

log = logging.getLogger("ott.stream.client")

MAX_PLAYOUT = 2.0      # s: maior atraso de playout (o max_delay do buffer)


class StreamStats:
    """Contadores do fluxo recebido."""

    def __init__(self):
        self.received = 0
        self.lost = 0             # nº de sequência que nunca chegaram (estimativa)
        self.late = 0             # chegaram depois de um mais recente: descartados
        self.jitter = 0.0         # segundos, média exponencial do RFC 3550
        self.restarts = 0         # vezes que a emissão mudou (SSRC novo)
        self.ssrc = None
        self.last_seq = None
        self._last_transit = None

    def update(self, rtp, arrival):
        """Regista um pacote; devolve True se deve ser mostrado."""
        if rtp.ssrc != self.ssrc:
            if self.ssrc is not None:
                self.restarts += 1        # emissão nova: a sequência recomeça
            self.ssrc = rtp.ssrc
            self.last_seq = None
            self._last_transit = None
        if self.last_seq is not None and not seq_newer(rtp.seq, self.last_seq):
            self.late += 1
            return False
        if self.last_seq is not None:
            self.lost += ((rtp.seq - self.last_seq) & 0xFFFF) - 1
        self.last_seq = rtp.seq
        self.received += 1
        # jitter: variação do tempo de trânsito entre pacotes consecutivos
        transit = arrival - rtp.timestamp / RTP_CLOCK
        if self._last_transit is not None:
            d = abs(transit - self._last_transit)
            self.jitter += (d - self.jitter) / 16
        self._last_transit = transit
        return True

    def loss_ratio(self):
        total = self.received + self.lost
        return self.lost / total if total else 0.0

    def __str__(self):
        return (f"recebidos={self.received} perdidos={self.lost} "
                f"({self.loss_ratio():.1%}) descartados={self.late} "
                f"jitter={self.jitter * 1000:.2f} ms"
                + (f" reinicios={self.restarts}" if self.restarts else ""))


def _transit_change(previous, arrival, timestamp):
    """|D| do RFC 3550 entre dois (chegada, timestamp), sem salto na volta dos 32 bits."""
    ticks = ((timestamp - previous[1] + 0x80000000) & 0xFFFFFFFF) - 0x80000000
    return abs((arrival - previous[0]) - ticks / RTP_CLOCK)


class ReceiverStats:
    """Estatísticas de um recetor: por imagem e, à parte, por pacote RTP.

    Por imagem: ``received`` (entregues a ``on_frame``), ``lost`` (buracos no
    número de imagem entre entregas), ``late`` (chegaram mas já não servem),
    ``recovered`` (refeitas pela paridade), ``incomplete`` (abandonadas na
    montagem) e ``display_jitter`` (variação dos instantes de entrega). Numa
    imagem por pacote (PT 26) o número de imagem é o número de sequência e sem
    playout os valores são os de ``StreamStats``.

    Por pacote: ``packets``, ``packets_lost`` (esperados - recebidos, como no
    RFC 3550: a reordenação não conta como perda) e ``jitter``. Os contadores
    acumulam entre emissões (SSRC); ``rr_snapshot`` e ``rr_frames``, usados nos
    relatórios do recetor, são só da emissão atual.
    """

    def __init__(self):
        self.lock = threading.RLock()
        self.received = 0
        self.lost = 0
        self.late = 0
        self.recovered = 0
        self.incomplete = 0
        self.jitter = 0.0            # segundos
        self.display_jitter = 0.0    # segundos
        self.restarts = 0
        self.ssrc = None
        self.last_seq = None         # maior número de sequência da emissão atual
        self.packets = 0
        self.packets_lost = 0
        self.playout_delay = 0.0     # segundos acrescentados pelo buffer
        self.mode = "jpeg"           # "jpeg", "frag" ou "frag+fec"
        self._expected_before = 0    # pacotes esperados nas emissões anteriores
        self._packets_before = 0     # e os recebidos
        self._base = self._highest = None   # sequência estendida da emissão atual
        self._frames_before = (0, 0, 0)     # (received, lost, recovered) das anteriores
        self._new_source()

    def _new_source(self):
        self.last_seq = None
        self.mode = "jpeg"
        self.playout_delay = 0.0
        self._last_frame = None      # nº da última imagem entregue
        self._last_packet = None     # (chegada, timestamp)
        self._last_display = None    # (entrega, timestamp)

    def source(self, ssrc):
        """Regista o SSRC de um pacote; True se a emissão mudou (ou é a primeira)."""
        if ssrc == self.ssrc:
            return False
        if self.ssrc is not None:
            self.restarts += 1       # emissão nova: as sequências recomeçam
            self._expected_before = self._expected()
            self._packets_before = self.packets
            self._base = self._highest = None
            self._frames_before = (self.received, self.lost, self.recovered)
        self.ssrc = ssrc
        self._new_source()
        return True

    def _expected(self):
        if self._highest is None:
            return self._expected_before
        return self._expected_before + self._highest - self._base + 1

    def packet(self, rtp, arrival):
        """Conta um pacote RTP da emissão atual."""
        self.packets += 1
        if self._highest is None:
            self._base = self._highest = rtp.seq
            newer = True
        else:
            delta = ((rtp.seq - self._highest + 0x8000) & 0xFFFF) - 0x8000
            newer = delta > 0
            self._base = min(self._base, self._highest + delta)
            self._highest = max(self._highest, self._highest + delta)
        self.packets_lost = max(0, self._expected() - self.packets)
        if not newer:
            return                   # o jitter só segue os pacotes por ordem
        self.last_seq = rtp.seq
        if self._last_packet is not None:
            d = _transit_change(self._last_packet, arrival, rtp.timestamp)
            self.jitter += (d - self.jitter) / 16
        self._last_packet = (arrival, rtp.timestamp)

    def is_newer(self, frame_no):
        return self._last_frame is None or seq_newer(frame_no, self._last_frame)

    def delivered(self, frame_no, timestamp, when):
        """Conta uma imagem entregue a ``on_frame`` no instante ``when``."""
        if self._last_frame is not None and seq_newer(frame_no, self._last_frame):
            self.lost += ((frame_no - self._last_frame) & 0xFFFF) - 1
        self._last_frame = frame_no
        self.received += 1
        if self._last_display is not None:
            d = _transit_change(self._last_display, when, timestamp)
            self.display_jitter += (d - self.display_jitter) / 16
        self._last_display = (when, timestamp)

    def loss_ratio(self):
        total = self.received + self.lost
        return self.lost / total if total else 0.0

    def packet_loss_ratio(self):
        with self.lock:
            expected = self._expected()
            return self.packets_lost / expected if expected else 0.0

    def rr_snapshot(self):
        """(pacotes esperados, recebidos, maior sequência estendida) da emissão atual,
        para os relatórios do recetor (no RFC 3550 são por origem, ou seja, por SSRC)."""
        with self.lock:
            return (self._expected() - self._expected_before,
                    self.packets - self._packets_before, self._highest or 0)

    def rr_frames(self):
        """(imagens entregues, perdidas, recuperadas) da emissão atual."""
        with self.lock:
            now = self.received, self.lost, self.recovered
            return tuple(a - b for a, b in zip(now, self._frames_before))

    def __str__(self):
        with self.lock:
            text = (f"recebidos={self.received} perdidos={self.lost} "
                    f"({self.loss_ratio():.1%}) descartados={self.late} "
                    f"jitter={self.jitter * 1000:.2f} ms")
            if self.restarts:
                text += f" reinicios={self.restarts}"
            if self.mode != "jpeg":
                text += (f" modo={self.mode} pacotes_perdidos={self.packets_lost} "
                         f"({self.packet_loss_ratio():.1%}) recuperadas={self.recovered} "
                         f"incompletas={self.incomplete}")
            if self.playout_delay:
                text += (f" playout={self.playout_delay * 1000:.0f} ms "
                         f"jitter_ecra={self.display_jitter * 1000:.2f} ms")
            return text


def parse_playout(text):
    """Valor de ``--playout``: "adaptive" ou um atraso fixo em ms (devolvido em segundos)."""
    if text == "adaptive":
        return text
    try:
        ms = float(text)
    except ValueError:
        ms = math.nan
    if not 0 < ms <= MAX_PLAYOUT * 1000:
        raise argparse.ArgumentTypeError(
            f"'adaptive' ou milissegundos acima de 0 e até {MAX_PLAYOUT * 1000:.0f}")
    return ms / 1000


class FrameSaver:
    """Guarda a imagem mais recente de um fluxo num ficheiro JPEG (para o painel web mostrar o vídeo).

    Escreve no máximo ``fps`` imagens por segundo, de forma atómica (ficheiro temporário + rename), para o painel nunca ler
    uma imagem a meio.
    """

    def __init__(self, path, fps=10.0):
        self.path = path
        self.min_gap = 1.0 / fps
        self._last = 0.0
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

    def __call__(self, frame, rtp=None):
        now = time.monotonic()
        if now - self._last < self.min_gap:
            return
        self._last = now
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "wb") as f:
                f.write(frame)
            os.replace(tmp, self.path)
        except OSError as e:
            log.debug("não guardei a imagem: %s", e)


class StreamReceiver:
    """Escuta numa porta UDP e entrega as imagens do fluxo a ``on_frame``.

    ``playout`` é None (a imagem é entregue logo que está completa), "adaptive"
    ou um atraso fixo em segundos; com playout é preciso chamar ``start()``,
    que arranca a thread que entrega as imagens.
    """

    def __init__(self, origin, flow, port=DATA_PORT, bind="0.0.0.0", on_frame=None,
                 listen=True, playout=None, playout_k=4.0):
        self.origin = origin       # servidor de onde se aceitam pacotes (None: nenhum, ainda)
        self.flow = flow
        self.subscription = None   # nome da subscrição sem servidor fixo (D38), se for o caso
        self.on_frame = on_frame or (lambda frame, rtp: None)
        self.stats = ReceiverStats()
        self._assembler = FrameAssembler()
        self._playout = None
        if playout is not None:
            self._playout = PlayoutBuffer(
                k=playout_k, fixed=None if playout == "adaptive" else float(playout),
                max_delay=MAX_PLAYOUT)
        # o mesmo lock protege as estatísticas, a montagem e o buffer
        self._cond = threading.Condition(self.stats.lock)
        self.sock = None
        if listen:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.bind((bind, port))
            self.sock.settimeout(1.0)
            self.port = self.sock.getsockname()[1]
        else:
            # O OverlayForwarder owns the shared UDP socket and calls handle().
            self.port = port
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True, name="stream-rx")
        self._player = None

    def start(self):
        if self.sock is not None:
            self._thread.start()
        if self._playout is not None:
            self._player = threading.Thread(target=self._play_loop, daemon=True,
                                            name="stream-playout")
            self._player.start()
        return self

    def stop(self):
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        for thread in (self._thread, self._player):
            if (thread is not None and thread.is_alive()
                    and thread is not threading.current_thread()):
                thread.join(2)
        if self.sock is not None:
            self.sock.close()

    def _run(self):
        while not self._stop.is_set():
            try:
                data = self.sock.recv(65535)
            except socket.timeout:
                continue                    # sem vídeo por agora: continuar à espera
            except OSError:
                break                       # socket fechado em stop()
            self.handle(data, time.monotonic())

    def handle(self, data, arrival):
        try:
            origin, flow, rtp_bytes = unpack_data(data)
            rtp = RtpPacket.decode(rtp_bytes)
        except PacketError as e:
            log.debug("pacote ignorado: %s", e)
            return
        if (origin, flow) != (self.origin, self.flow):
            return                          # outro fluxo
        ready = []
        with self._cond:
            stats, buf = self.stats, self._playout
            if stats.source(rtp.ssrc):      # emissão nova: nada do que havia serve
                self._assembler.reset()
                if buf is not None:
                    buf.reset()
            stats.packet(rtp, arrival)
            for frame_no, timestamp, jpeg in self._images(rtp, arrival):
                if buf is None:
                    if stats.is_newer(frame_no):
                        stats.delivered(frame_no, timestamp, arrival)
                        ready.append(jpeg)
                    else:
                        stats.late += 1
                    continue
                late = buf.late
                if buf.push(frame_no, timestamp, (jpeg, rtp), arrival):
                    self._cond.notify_all()
                stats.late += buf.late - late   # as repetidas não contam
                stats.playout_delay = buf.delay
        for jpeg in ready:
            self.on_frame(jpeg, rtp)

    def _images(self, rtp, arrival):
        """Imagens que este pacote completa: [(nº, timestamp, JPEG)]."""
        stats = self.stats
        if rtp.pt not in (PT_FRAG, PT_FEC):
            stats.mode = "jpeg"             # uma imagem por pacote
            return [(rtp.seq, rtp.timestamp, rtp.payload)]
        if stats.mode != "frag+fec":
            stats.mode = "frag+fec" if rtp.pt == PT_FEC else "frag"
        assembler = self._assembler
        images = assembler.add(rtp, arrival)
        stats.recovered, stats.incomplete = assembler.recovered, assembler.incomplete
        return [(i.frame_no, i.timestamp, i.data) for i in images]

    def play(self, now):
        """Entrega as imagens cujo instante de playout chegou (só com playout).

        Devolve o instante da próxima, ou None se o buffer ficou vazio.
        """
        if self._playout is None:
            return None
        with self._cond:
            due = self._playout.pop_due(now)
            for frame_no, timestamp, _ in due:
                self.stats.delivered(frame_no, timestamp, now)
            deadline = self._playout.next_deadline()
        for _, _, (jpeg, rtp) in due:
            try:
                self.on_frame(jpeg, rtp)
            except Exception:               # um erro a mostrar não pode parar o playout
                log.exception("erro ao entregar uma imagem")
        return deadline

    def _play_loop(self):
        while not self._stop.is_set():
            self.play(time.monotonic())
            with self._cond:
                if self._stop.is_set():
                    break
                deadline = self._playout.next_deadline()
                wait = None if deadline is None else deadline - time.monotonic()
                if wait is None or wait > 0:
                    self._cond.wait(wait)   # acordado por handle() ou stop()


def run_gui(receiver, title):
    """Janela Tkinter que mostra a imagem mais recente (como no exemplo)."""
    import io
    import tkinter as tk
    from PIL import Image, ImageTk

    root = tk.Tk()
    root.title(title)
    label = tk.Label(root, text="à espera do vídeo...", width=48, height=18)
    label.pack(padx=5, pady=5)
    status = tk.Label(root, text="", anchor="w")
    status.pack(fill="x", padx=5)

    latest = {"frame": None}
    receiver.on_frame = lambda frame, rtp: latest.update(frame=frame)

    def refresh():
        frame, latest["frame"] = latest["frame"], None
        if frame is not None:
            try:
                photo = ImageTk.PhotoImage(Image.open(io.BytesIO(frame)))
                label.configure(image=photo, width=photo.width(), height=photo.height())
                label.image = photo
            except Exception as e:          # imagem corrompida: salta-se
                log.debug("imagem inválida: %s", e)
        status.configure(text=str(receiver.stats))
        root.after(20, refresh)             # a GUI só pode ser mexida nesta thread

    refresh()
    root.mainloop()


def main(argv=None):
    p = argparse.ArgumentParser(description="cliente de streaming isolado (sem overlay)")
    p.add_argument("--origin", default="S1")
    p.add_argument("--flow", default="filme_a")
    p.add_argument("--port", type=int, default=DATA_PORT)
    p.add_argument("--no-gui", action="store_true", help="só escrever estatísticas")
    p.add_argument("--playout", type=parse_playout, metavar="adaptive|MS",
                   help="mostrar cada imagem no seu instante de playout, com atraso "
                        "adaptativo ou fixo (ms)")
    p.add_argument("--playout-k", type=float, default=4.0, metavar="K",
                   help="desvios no atraso adaptativo (default: 4)")
    args = p.parse_args(argv)
    if not (math.isfinite(args.playout_k) and args.playout_k >= 0):
        p.error("--playout-k tem de ser finito e maior ou igual a zero")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    receiver = StreamReceiver(args.origin, args.flow, port=args.port,
                              playout=args.playout, playout_k=args.playout_k).start()
    log.info("à escuta de %s:%s na porta UDP %d", args.origin, args.flow, receiver.port)
    try:
        if args.no_gui:
            while True:
                time.sleep(2)
                log.info("%s", receiver.stats)
        else:
            run_gui(receiver, f"OTT - {args.origin}:{args.flow}")
    except KeyboardInterrupt:
        pass
    finally:
        receiver.stop()
        log.info("final: %s", receiver.stats)


if __name__ == "__main__":
    main()
