"""Buffer de playout do recetor, fixo ou adaptativo (D45).

Segue o atraso de playout da matéria (Kurose & Ross, 7.ª ed., secção 9.3). Por cada
imagem completa (uma observação por imagem, no instante em que chega o último
pacote necessário: é só aí que pode ser mostrada) estima-se o atraso e o seu desvio médio (EWMA):

    d = (1 - alpha) d + alpha (r - t)
    v = (1 - beta) v + beta |r - t - d|

em que ``t`` é o timestamp RTP (em segundos) e ``r`` o instante em que a imagem
ficou completa. A
imagem com timestamp ``t`` é mostrada em ``t + offset``, com
``offset = d + max(K v, min_delay)`` calculado só no início de um surto e fixo
durante ele (a margem mínima, adaptação nossa, cobre o escalonamento das threads
quando a rede quase não tem jitter e ``K v`` é ínfimo). O
vídeo não tem os silêncios da voz, por isso (adaptação nossa) um surto novo
começa no arranque, após ``reset()`` (SSRC novo), após uma pausa de pelo menos
``spurt_gap``, ao fim de ``late_resync`` imagens tardias seguidas ou, para o
atraso também poder descer, a cada ``spurt_every`` segundos de timestamp (o do
arranque, ainda com ``v = 0``, é revisto ao fim de ``FIRST_REVIEW``).

Uma descida do offset não altera o instante das imagens já em espera, que
continuam a sair por ordem de timestamp, nem recusa por si só a primeira imagem
do surto novo ou anteriores a ela, se ainda chegassem a tempo com o offset
antigo.

Os relógios do emissor e do recetor não têm a mesma origem (o timestamp ainda
por cima dá a volta nos 32 bits), por isso ``d`` e ``offset`` são valores sem
significado isolado: incluem a diferença entre os dois relógios. O atraso
acrescentado pelo buffer é ``delay``.

Não usa threads nem lê o relógio: os instantes são dados por quem chama.
"""
import bisect

from .rtp import RTP_CLOCK

FIRST_REVIEW = 1.0      # s: revisão do offset do arranque
_EPS = 1e-6             # s: folga para os erros de vírgula flutuante
AHEAD_MARGIN = 1.0      # s: uma imagem devida para lá de max_delay + isto é recusada
MAX_QUEUE = 256         # imagens em espera (12 s a 20/s, muito acima de max_delay)


class PlayoutBuffer:
    """Guarda as imagens até ao seu instante de playout.

    ``fixed`` (segundos) escolhe o atraso fixo: ``offset`` é o primeiro
    ``r - t`` mais ``fixed`` e só muda com ``reset()`` ou ao fim de
    ``late_resync`` imagens tardias seguidas (reancora na última). Sem ele o atraso é
    adaptativo, nunca abaixo de ``min_delay``. Em ambos os casos ``max_delay``
    limita o atraso acrescentado.
    """

    def __init__(self, alpha=0.1, beta=0.1, k=4.0, fixed=None, max_delay=2.0,
                 spurt_gap=1.0, late_resync=3, spurt_every=5.0, min_delay=0.010):
        self.alpha = alpha
        self.beta = beta
        self.k = k
        self.fixed = fixed
        self.max_delay = max_delay
        self.min_delay = min_delay
        self.spurt_gap = spurt_gap
        self.late_resync = late_resync
        self.spurt_every = spurt_every
        self.late = 0               # imagens recusadas por chegarem tarde
        self.reset()

    def reset(self):
        """Esquece a emissão atual (imagens em espera e estimativas)."""
        self.d = 0.0
        self.v = 0.0
        self.offset = 0.0
        self.delay = 0.0            # atraso acrescentado no surto atual (s)
        self._first = None          # primeiro r - t (None: ainda sem amostras)
        self._ts_ref = None         # maior timestamp visto, já desdobrado
        self._newest = None         # maior timestamp de imagem (None: sem surto)
        self._played = None         # timestamp da última imagem entregue
        self._late_run = 0
        self._ahead_run = 0
        self._spurt_ts = None       # timestamp da imagem que abriu o surto
        self._prev_offset = 0.0     # offset do surto anterior
        self._review = 0.0          # duração máxima do surto atual (s)
        self._queue = []            # (timestamp desdobrado, instante, nº, ts, imagem)

    @property
    def size(self):
        return len(self._queue)

    def observe(self, timestamp, arrival):
        """Acrescenta uma amostra às estimativas; ``push`` já o faz por cada imagem."""
        sample = arrival - self._unwrap(timestamp) / RTP_CLOCK
        if self._first is None:
            # arrancar em zero levaria imenso a convergir: os relógios diferem
            self._first = self.d = sample
            return
        self.d = (1 - self.alpha) * self.d + self.alpha * sample
        self.v = (1 - self.beta) * self.v + self.beta * abs(sample - self.d)

    def push(self, frame_no, timestamp, frame, arrival):
        """Guarda uma imagem; devolve False se já não serve (tardia ou repetida)."""
        ts = self._unwrap(timestamp)
        pos = bisect.bisect_left(self._queue, (ts,))
        if ts == self._played or (pos < len(self._queue) and self._queue[pos][0] == ts):
            return False            # repetida: não conta como tardia
        self.observe(timestamp, arrival)

        if self._newest is None:
            self._start_spurt(ts)
            self._prev_offset = self.offset
            self._review = min(FIRST_REVIEW, self.spurt_every)
        elif self.fixed is None and (
                ts - self._newest >= self.spurt_gap * RTP_CLOCK
                or ts - self._spurt_ts >= self._review * RTP_CLOCK):
            self._start_spurt(ts)
        self._newest = ts if self._newest is None else max(self._newest, ts)

        too_old = self._played is not None and ts < self._played
        if too_old or self._missed(ts, arrival):
            self._late_run += 1
            if self._late_run >= self.late_resync:
                # o atraso da rede mudou (p. ex. o caminho overlay é outro): esta imagem
                # é já a primeira do surto novo e, no modo fixo, a nova âncora
                if self.fixed is not None:
                    self._first = arrival - ts / RTP_CLOCK
                self._start_spurt(ts)
            if too_old or self._missed(ts, arrival):
                self.late += 1
                return False
        self._late_run = 0
        # o timestamp vem da rede: um valor absurdo ficaria na fila sem nunca vencer
        if self._due(ts) - arrival > self.max_delay + AHEAD_MARGIN:
            self._ahead_run += 1
            if self._ahead_run >= self.late_resync:
                self.reset()        # não é um caso isolado: recomeçar a estimativa
            return False
        self._ahead_run = 0
        if len(self._queue) >= MAX_QUEUE:
            return False
        self._queue.insert(pos, (ts, self._due(ts), frame_no, timestamp, frame))
        return True

    def pop_due(self, now):
        """Retira as imagens cujo instante chegou, por ordem de timestamp."""
        due = []
        # só a partir da cabeça: depois de o offset baixar, uma imagem mais
        # recente pode ter um instante anterior e tem de esperar pela mais antiga
        while self._queue and self._queue[0][1] - now <= _EPS:
            ts, _, frame_no, timestamp, frame = self._queue.pop(0)
            self._played = ts
            due.append((frame_no, timestamp, frame))
        return due

    def next_deadline(self):
        """Instante da próxima entrega, ou None se o buffer estiver vazio."""
        return self._queue[0][1] if self._queue else None

    def _start_spurt(self, ts):
        self._prev_offset = self.offset
        self._spurt_ts = ts
        self._review = self.spurt_every
        if self.fixed is None:
            base, delay = self.d, max(self.k * self.v, self.min_delay)
        else:
            base, delay = self._first, self.fixed
        self.delay = min(delay, self.max_delay)
        self.offset = base + self.delay
        self._late_run = 0

    def _missed(self, ts, arrival):
        offset = self.offset
        if ts <= self._spurt_ts:        # a descida, por si só, não a recusa
            offset = max(offset, self._prev_offset)
        return arrival - ts / RTP_CLOCK - offset > _EPS

    def _due(self, ts):
        return ts / RTP_CLOCK + self.offset

    def _unwrap(self, timestamp):
        """Timestamp de 32 bits -> contagem contínua (a mais próxima da última)."""
        if self._ts_ref is None:
            self._ts_ref = timestamp
            return timestamp
        delta = ((timestamp - self._ts_ref + 0x80000000) & 0xFFFFFFFF) - 0x80000000
        ts = self._ts_ref + delta
        self._ts_ref = max(self._ts_ref, ts)
        return ts
