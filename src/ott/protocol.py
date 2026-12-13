"""Formato das mensagens de controlo do overlay.

Cada mensagem é um objeto JSON precedido por 4 bytes (big-endian) com o
tamanho do JSON, de forma a delimitar mensagens sobre TCP:

    {"type": "<TIPO>", "src": "<id do nó emissor>", "data": {...}}

Os campos obrigatórios de cada tipo estão em REQUIRED e são validados tanto
ao enviar como ao receber (ver docs/protocolo.md).
"""
import json
import math
import struct

DEFAULT_PORT = 5000
MAX_MSG_SIZE = 1 << 20

_HEADER = struct.Struct("!I")


class ProtocolError(ValueError):
    """Mensagem malformada ou com campos em falta/inválidos."""


class MsgType:
    # Etapa 1 - topologia overlay
    HELLO = "HELLO"          # handshake entre vizinhos
    REGISTER = "REGISTER"    # nó -> bootstrapper
    REPLACE = "REPLACE"      # nó -> bootstrapper: pede vizinhos substitutos
    NEIGHBORS = "NEIGHBORS"  # bootstrapper -> nó (lista de vizinhos)
    ERROR = "ERROR"
    PING = "PING"            # keepalive (leva ts; serve para medir o RTT)
    PONG = "PONG"            # resposta ao PING (devolve o mesmo ts)
    BYE = "BYE"
    # Etapa 2 - anúncios e ativação de rotas
    ANNOUNCE = "ANNOUNCE"
    ACTIVATE = "ACTIVATE"
    DEACTIVATE = "DEACTIVATE"
    WITHDRAW = "WITHDRAW"    # nó -> vizinhos: perdeu o caminho para (servidor, fluxo)
    # Etapa 3 - teste de caminhos
    ROUTE_TEST = "ROUTE_TEST"
    # Extra (D46) - relatório do recetor, do cliente até ao servidor
    RECEIVER_REPORT = "RECEIVER_REPORT"


ALL_TYPES = frozenset(v for k, v in vars(MsgType).items() if not k.startswith("_"))


def _is_str(v):
    return isinstance(v, str) and v != ""


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _is_nonnegative_num(v):
    return _is_num(v) and math.isfinite(v) and v >= 0


def _is_pos_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def _is_nonnegative_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


# Limites do RECEIVER_REPORT: a origem guarda o que recebe, por isso não basta o tipo estar certo.
def _is_label(v):
    """Identificador curto e imprimível (sem caracteres de controlo nem surrogates)."""
    return isinstance(v, str) and 0 < len(v) <= 255 and v.isprintable()


def _is_counter(v):
    return _is_nonnegative_int(v) and v < 1 << 63


def _is_jitter(v):
    return _is_num(v) and 0 <= v <= 3600


def _is_fraction(v):
    return _is_num(v) and 0 <= v <= 1


def _is_id_list(v):
    return isinstance(v, list) and all(_is_str(i) for i in v)


MAX_PATH = 64


def _is_path(v):
    """Caminho acumulado de um ROUTE_TEST: 1 a MAX_PATH ids de nós."""
    return _is_id_list(v) and 1 <= len(v) <= MAX_PATH


def _is_neighbor_list(v):
    return isinstance(v, list) and all(
        isinstance(n, dict) and _is_str(n.get("id")) and _is_str(n.get("host"))
        and isinstance(n.get("port"), int) and not isinstance(n.get("port"), bool)
        for n in v)


# campos obrigatórios em "data" por tipo: {campo: predicado}
REQUIRED = {
    MsgType.PING: {"ts": _is_num},
    MsgType.PONG: {"ts": _is_num},
    MsgType.NEIGHBORS: {"neighbors": _is_neighbor_list},
    MsgType.ERROR: {"reason": _is_str},
    MsgType.REPLACE: {"have": _is_id_list, "lost": _is_id_list, "need": _is_pos_int},
    MsgType.ANNOUNCE: {
        "server_id": _is_str, "flow": _is_str,
        "epoch": _is_pos_int, "metric": _is_nonnegative_num,
    },
    MsgType.ACTIVATE: {"server_id": _is_str, "flow": _is_str},
    MsgType.DEACTIVATE: {"server_id": _is_str, "flow": _is_str},
    MsgType.WITHDRAW: {"server_id": _is_str, "flow": _is_str, "epoch": _is_pos_int},
    # Etapa 3: seq numera os testes de um servidor; path é o caminho já percorrido
    # (o servidor é o primeiro; cada nó junta o seu id antes de reenviar)
    MsgType.ROUTE_TEST: {"server_id": _is_str, "flow": _is_str, "seq": _is_pos_int,
                         "path": _is_path},
    # D46: perdas por pacote RTP; jitter em segundos; hops conta os nós que o reenviaram
    MsgType.RECEIVER_REPORT: {
        "server_id": _is_label, "flow": _is_label, "client": _is_label,
        "ssrc": _is_counter, "fraction_lost": _is_fraction,
        "lost": _is_counter, "highest_seq": _is_counter,
        "jitter": _is_jitter, "hops": _is_counter,
    },
}

# campos opcionais em "data": se estiverem presentes, têm de ser válidos
OPTIONAL = {
    # subscrições agregadas por ramo: subscriber_id é só informativo (quem abriu
    # ou fechou o ramo), não identifica a subscrição
    MsgType.ACTIVATE: {"subscriber_id": _is_str},
    MsgType.DEACTIVATE: {"subscriber_id": _is_str},
    # atraso acumulado desde o servidor (s); ausente = desconhecido (infinito)
    MsgType.ANNOUNCE: {"delay": _is_nonnegative_num},
    # contagens por imagem (recebidas, perdidas, recuperadas pela paridade)
    MsgType.RECEIVER_REPORT: {"frames": _is_counter, "frames_lost": _is_counter,
                              "recovered": _is_counter},
}


def make_msg(msg_type, src, **data):
    return {"type": msg_type, "src": src, "data": data}


def validate(msg):
    """Devolve a mensagem se for válida; levanta ProtocolError caso contrário."""
    if not isinstance(msg, dict):
        raise ProtocolError("mensagem não é um objeto JSON")
    mtype = msg.get("type")
    if mtype not in ALL_TYPES:
        raise ProtocolError(f"tipo desconhecido: {mtype!r}")
    if not _is_str(msg.get("src")):
        raise ProtocolError(f"{mtype}: campo 'src' em falta ou inválido")
    data = msg.get("data")
    if not isinstance(data, dict):
        raise ProtocolError(f"{mtype}: campo 'data' em falta ou inválido")
    for field, ok in REQUIRED.get(mtype, {}).items():
        if field not in data:
            raise ProtocolError(f"{mtype}: falta o campo '{field}'")
        if not ok(data[field]):
            raise ProtocolError(f"{mtype}: campo '{field}' inválido: {data[field]!r}")
    for field, ok in OPTIONAL.get(mtype, {}).items():
        if field in data and not ok(data[field]):
            raise ProtocolError(f"{mtype}: campo '{field}' inválido: {data[field]!r}")
    return msg


def send_msg(sock, msg):
    validate(msg)
    raw = json.dumps(msg, separators=(",", ":")).encode()
    if len(raw) > MAX_MSG_SIZE:
        raise ProtocolError("mensagem demasiado grande")
    sock.sendall(_HEADER.pack(len(raw)) + raw)


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock):
    """Lê uma mensagem; devolve None se a ligação foi fechada.

    Levanta ProtocolError se o conteúdo não for uma mensagem válida.
    """
    header = _recv_exact(sock, _HEADER.size)
    if header is None:
        return None
    (size,) = _HEADER.unpack(header)
    if size > MAX_MSG_SIZE:
        raise ProtocolError("mensagem demasiado grande")
    raw = _recv_exact(sock, size)
    if raw is None:
        return None
    try:
        msg = json.loads(raw)
    except ValueError as e:  # inclui JSONDecodeError e UnicodeDecodeError
        raise ProtocolError(f"JSON inválido: {e}") from e
    return validate(msg)
