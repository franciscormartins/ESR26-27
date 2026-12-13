"""Fragmentação de imagens JPEG em vários pacotes RTP, com paridade XOR (D44).

Cada payload RTP do modo fragmentado leva um cabeçalho de 8 bytes:

    +--------+-----+-----+---------+------------------+
    |  img   | idx |  n  | tamanho |      dados       |
    |  2 B   | 1 B | 1 B |   4 B   |                  |
    +--------+-----+-----+---------+------------------+

img é o número da imagem (16 bits, dá a volta), idx o índice do fragmento
(0..n-1), n o número de fragmentos de dados (1..255) e tamanho o número de
bytes do JPEG completo.

- PT 96 (dados): ``imagem[idx*S:(idx+1)*S]``; todos têm S bytes exceto o
  último, que leva marker=1.
- PT 97 (paridade, opcional): idx == n; XOR dos n fragmentos, preenchidos com
  zeros até ao maior. Permite refazer um fragmento perdido por imagem.

Todos os pacotes de uma imagem têm o mesmo timestamp e números de sequência
consecutivos. S não viaja no pacote: deduz-se do comprimento de qualquer
fragmento (com n e tamanho), o que também serve para validar o que chega da
rede.
"""
import struct
from collections import OrderedDict
from typing import NamedTuple

from .rtp import PacketError

PT_FRAG = 96
PT_FEC = 97
FRAG_HEADER_SIZE = 8
DEFAULT_FRAG_SIZE = 1400    # cabe numa MTU de 1500 com todos os cabeçalhos
MIN_FRAG_SIZE = 64
MAX_FRAGS = 255
MAX_FRAME = 1 << 22         # 4 MiB

_HEADER = struct.Struct("!HBBI")
_HISTORY = 64               # imagens já fechadas de que ainda há memória


def _xor(blocks, size):
    """XOR de blocos, cada um preenchido com zeros à direita até ``size``."""
    acc = 0
    for block in blocks:
        acc ^= int.from_bytes(block.ljust(size, b"\0"), "big")
    return acc.to_bytes(size, "big")


def fragment_frame(frame, frame_no, size=DEFAULT_FRAG_SIZE, fec=False):
    """Divide uma imagem em [(pt, marker, payload RTP)], pela ordem de envio.

    Levanta PacketError se a imagem não couber no formato (vazia, maior que
    MAX_FRAME ou com mais de MAX_FRAGS fragmentos).
    """
    if size < MIN_FRAG_SIZE:
        raise ValueError(f"fragmentos com menos de {MIN_FRAG_SIZE} bytes")
    total = len(frame)
    if not 0 < total <= MAX_FRAME:
        raise PacketError(f"imagem com {total} bytes (1 a {MAX_FRAME})")
    n = (total + size - 1) // size
    if n > MAX_FRAGS:
        raise PacketError(f"imagem precisa de {n} fragmentos (máximo {MAX_FRAGS})")
    frame_no &= 0xFFFF
    chunks = [frame[i * size:(i + 1) * size] for i in range(n)]
    packets = [(PT_FRAG, int(idx == n - 1), _HEADER.pack(frame_no, idx, n, total) + chunk)
               for idx, chunk in enumerate(chunks)]
    if fec:
        parity = _xor(chunks, len(chunks[0]))
        packets.append((PT_FEC, 0, _HEADER.pack(frame_no, n, n, total) + parity))
    return packets


def _frag_size(idx, n, total, length):
    """S implicado por um fragmento, ou None se os campos não forem coerentes."""
    if n == 1:
        return total if length == total else None
    if idx == n - 1:                        # último: tamanho - (n-1)*S bytes
        size, rest = divmod(total - length, n - 1)
        return size if rest == 0 and length <= size else None
    # os restantes (e a paridade) têm S bytes
    return length if (total + length - 1) // length == n else None


def parse_fragment(payload):
    """Devolve (img, idx, n, tamanho, dados); levanta PacketError se inválido."""
    if len(payload) <= FRAG_HEADER_SIZE:
        raise PacketError("fragmento demasiado curto")
    frame_no, idx, n, total = _HEADER.unpack_from(payload)
    data = payload[FRAG_HEADER_SIZE:]
    if not 1 <= n <= MAX_FRAGS or idx > n:
        raise PacketError(f"índice de fragmento inválido ({idx} de {n})")
    if not n <= total <= MAX_FRAME:
        raise PacketError(f"tamanho de imagem inválido ({total})")
    if _frag_size(idx, n, total, len(data)) is None:
        raise PacketError("comprimento do fragmento incoerente com a imagem")
    return frame_no, idx, n, total, data


class AssembledFrame(NamedTuple):
    frame_no: int
    timestamp: int
    data: bytes
    recovered: bool


class _Pending:
    def __init__(self, shape, arrival):
        self.shape = shape          # (n, tamanho, S)
        self.arrival = arrival      # chegada do primeiro fragmento
        self.parts = {}             # idx -> dados (idx == n é a paridade)


class FrameAssembler:
    """Junta os fragmentos (PT 96/97) de várias imagens em paralelo.

    Aceita qualquer ordem e duplicados. Uma imagem que não se completa é
    abandonada ao fim de ``timeout`` segundos ou quando há mais de
    ``max_pending`` por completar; ambos os casos contam em ``incomplete``.
    Os pacotes inválidos são ignorados e contam em ``invalid``.
    """

    def __init__(self, max_pending=8, timeout=1.0):
        self.max_pending = max_pending
        self.timeout = timeout
        self.recovered = 0
        self.incomplete = 0
        self.duplicates = 0
        self.invalid = 0
        self._pending = OrderedDict()   # (img, timestamp) -> _Pending
        self._done = OrderedDict()      # (img, timestamp) -> índices já vistos
        self._rebuilt = {}              # (img, timestamp) -> índice refeito pelo XOR

    def reset(self):
        """Esquece as imagens em curso (emissão nova); os contadores ficam."""
        self._pending.clear()
        self._done.clear()
        self._rebuilt.clear()

    def add(self, rtp, arrival):
        """Acrescenta um RtpPacket; devolve as imagens que ficaram completas."""
        self._expire(arrival)
        try:
            frame_no, idx, n, total, data = parse_fragment(rtp.payload)
        except PacketError:
            self.invalid += 1
            return []
        parity = idx == n
        if rtp.pt != (PT_FEC if parity else PT_FRAG):
            self.invalid += 1
            return []

        key = (frame_no, rtp.timestamp)
        seen = self._done.get(key)
        if seen is not None:            # sobra de uma imagem já fechada
            if idx in seen:
                self.duplicates += 1
            seen.add(idx)
            if self._rebuilt.get(key) == idx:   # não se perdeu, só vinha atrasado
                del self._rebuilt[key]
                self.recovered -= 1
            return []

        shape = (n, total, _frag_size(idx, n, total, len(data)))
        image = self._pending.get(key)
        if image is None:
            while len(self._pending) >= self.max_pending:
                self._abandon(next(iter(self._pending)))
            image = self._pending[key] = _Pending(shape, arrival)
        elif image.shape != shape:
            self.invalid += 1
            return []
        if idx in image.parts:
            self.duplicates += 1
            return []
        image.parts[idx] = data
        return self._complete(key, image)

    def _complete(self, key, image):
        n, total, size = image.shape
        missing = [i for i in range(n) if i not in image.parts]
        recovered = False
        if missing:
            if len(missing) > 1 or n not in image.parts:
                return []
            idx = missing[0]
            length = size if idx < n - 1 else total - (n - 1) * size
            image.parts[idx] = _xor(image.parts.values(), size)[:length]
            recovered = True
            self.recovered += 1
        data = b"".join(image.parts[i] for i in range(n))
        if recovered:
            del image.parts[idx]        # refeito: se ainda chegar, não é duplicado
            self._rebuilt[key] = idx
        self._close(key)
        return [AssembledFrame(key[0], key[1], data, recovered)]

    def _close(self, key):
        self._done[key] = set(self._pending.pop(key).parts)
        while len(self._done) > _HISTORY:
            self._rebuilt.pop(self._done.popitem(last=False)[0], None)

    def _abandon(self, key):
        self.incomplete += 1
        self._close(key)

    def _expire(self, now):
        for key in [k for k, p in self._pending.items() if now - p.arrival > self.timeout]:
            self._abandon(key)
