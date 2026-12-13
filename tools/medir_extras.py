#!/usr/bin/env python3
"""Mede os extras de streaming no CORE (cenário 2): fragmentação com FEC e playout adaptativo.

    python3 tools/medir_extras.py --dry-run              # o que vai fazer, a interface e a teoria (não precisa do CORE)
    python3 tools/medir_extras.py                        # tudo (abrir antes o cenario2 no CORE e fazer Start)
    python3 tools/medir_extras.py --only E1              # só um ensaio (ou um caso: E2/adaptativo)

O C1 é o cliente tratado e o C2 o de controlo: o ``netem`` põe-se só na interface do router virada ao C1. Cada
repetição relança os nós com as opções do caso, espera que os dois clientes recebam, aplica o ``netem``, deixa passar
o aquecimento e mede uma janela. As métricas são diferenças entre fotografias do ``status.json``. Os resultados ficam
em ``ott-logs/extras/`` (JSON e Markdown), gravados a cada repetição; ao voltar a correr saltam-se as já feitas
(``--novo`` recomeça).
"""
import argparse
import json
import math
import os
import signal
import statistics
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from ott.ctl.backend import BackendError, netem_command, parse_stream  # noqa: E402
from ott.ctl.control import build  # noqa: E402
from ott.ctl.plan import MOVIE, PlanError, load_plan, underlay_of  # noqa: E402
from ott.streaming.fragment import DEFAULT_FRAG_SIZE, fragment_frame  # noqa: E402
from ott.streaming.rtp import RTP_HEADER_SIZE, pack_data  # noqa: E402
from ott.streaming.server import MjpegFile  # noqa: E402

SCENARIO = "cenario2"
SERVER, FLOW = "S1", "filme_a"
TREATED, CONTROL = "C1", "C2"
OUTPUT = os.path.join(ROOT, "ott-logs", "extras")
REPEATS, E3_REPEATS = 5, 3
WARMUP, WINDOW = 10.0, 60.0
READY_TIMEOUT = 90.0
CONTROL_MIN_RATE, CONTROL_MAX_LOSS = 19.0, 1.0   # o C2 não tem netem: img/s e % perdidas
FRESH_AFTER = 5.0      # um estado mais antigo do que isto é de um nó que deixou de o escrever
IP_PAYLOAD = 1480      # bytes de dados por fragmento IP (MTU 1500)

E1_CONFIGS = (("base", ""), ("fragment", "fragment"), ("fragment+fec", "fragment,fec"))
E2_CONFIGS = (("desligado", ""), ("fixo60ms", "playout=60"), ("adaptativo", "playout=adaptive"))
E3_CONFIG = ("fragment+fec+adaptativo", "fragment,fec,playout=adaptive")

# (chave, título da coluna) por ensaio
COLUMNS = {
    "E1": [("img_perdidas_pct", "imagens perdidas %"), ("nao_entregues_pct", "não entregues %"),
           ("pacotes_perdidos_pct", "pacotes perdidos %"), ("recuperadas", "recuperadas"),
           ("incompletas", "incompletas"), ("img_s", "img/s"), ("datagramas_por_imagem", "datagramas/img no S1"),
           ("c2_perdidas_pct", "C2 perdidas %")],
    "E2": [("jitter_ms", "jitter de rede ms"), ("display_jitter_ms", "jitter de apresentação ms"),
           ("playout_ms", "atraso de playout ms"), ("tardias", "tardias"), ("img_perdidas_pct", "imagens perdidas %"),
           ("nao_entregues_pct", "não entregues %"), ("img_s", "img/s"), ("c2_perdidas_pct", "C2 perdidas %")],
}
COLUMNS["E3"] = COLUMNS["E1"][:-1] + [c for c in COLUMNS["E2"] if c not in COLUMNS["E1"]] + [COLUMNS["E1"][-1]]


class MeasureError(RuntimeError):
    pass


# -- protocolo ----------------------------------------------------------

def _trial(ensaio, config, stream, condition, netem, reps):
    return {"id": f"{ensaio}/{config}/{condition}", "ensaio": ensaio, "config": config, "stream": stream,
            "condition": condition, "netem": netem, "reps": reps}


def build_trials(repeats=REPEATS):
    out = []
    for loss in (1, 5, 10):
        out += [_trial("E1", name, stream, f"perdas{loss}", {"loss": str(loss)}, repeats) for name, stream in E1_CONFIGS]
    for delay, jitter in ((20, 15), (50, 30)):
        out += [_trial("E2", name, stream, f"atraso{delay}+-{jitter}", {"delay": f"{delay}ms", "jitter": f"{jitter}ms"},
                       repeats) for name, stream in E2_CONFIGS]
    out.append(_trial("E3", E3_CONFIG[0], E3_CONFIG[1], "perdas5+atraso20+-15",
                      {"loss": "5", "delay": "20ms", "jitter": "15ms"}, min(E3_REPEATS, repeats)))
    return out


def select_trials(trials, only):
    """``only``: ids ou prefixos separados por vírgulas (``E1``, ``E2/adaptativo``)."""
    if not only:
        return trials
    wanted = [w.strip().rstrip("/") for w in only.split(",") if w.strip()]
    chosen = []
    for w in wanted:
        match = [t for t in trials if t["id"] == w or t["id"].startswith(w + "/")]
        if not match:
            raise MeasureError(f"nenhum ensaio corresponde a {w!r} (ex.: E1, E2/adaptativo)")
        chosen += [t for t in match if t not in chosen]
    return chosen


def find_interface(plan, client=TREATED):
    """(router, interface) virada ao cliente, lida do desenho do CORE."""
    core = plan.nodes[client].core
    under = underlay_of(plan)
    routers = {u["name"] for u in under["nodes"] if u["type"] == "router"}
    found = []
    for link in under["links"]:
        if link["a"] == core and link["b"] in routers:
            found.append((link["b"], link["ib"]))
        elif link["b"] == core and link["a"] in routers:
            found.append((link["a"], link["ia"]))
    if len(found) != 1:
        raise MeasureError(f"esperava uma ligação de um router ao {client}, há {len(found)}: {found}")
    return found[0]


# -- teoria ---------------------------------------------------------------

def movie_frames(path=MOVIE):
    video = MjpegFile(path, loop=False)
    try:
        frames = []
        while (frame := video.next_frame()) is not None:
            frames.append(frame)
        return frames
    finally:
        video.close()


def packet_counts(frames, origin=SERVER, flow=FLOW, size=DEFAULT_FRAG_SIZE):
    """Por imagem: fragmentos IP do datagrama único (k) e nº de fragmentos aplicacionais (n)."""
    header = len(pack_data(origin, flow, b"")) + RTP_HEADER_SIZE
    k = [math.ceil((8 + header + len(f)) / IP_PAYLOAD) for f in frames]     # 8 = cabeçalho UDP
    n = [len(fragment_frame(f, 1, size)) for f in frames]
    return k, n


def theory(k, n, p):
    """Fração de imagens perdidas com perdas independentes ``p`` por pacote, e datagramas por imagem."""
    mean = statistics.mean
    return {
        "base": mean(1 - (1 - p) ** x for x in k),
        "fragment": mean(1 - (1 - p) ** x for x in n),
        "fragment+fec": mean(1 - (1 - p) ** (x + 1) - (x + 1) * p * (1 - p) ** x for x in n),
        # exatamente um dado perdido e a paridade chegou
        "recuperadas": mean(x * p * (1 - p) ** x for x in n),
    }


def theory_table(k, n):
    mean = statistics.mean
    return {"imagens": len(n), "k_ip_medio": mean(k), "n_medio": mean(n),
            "datagramas_por_imagem": {"base": 1.0, "fragment": mean(n), "fragment+fec": mean(n) + 1},
            "perdas": {str(p): theory(k, n, p / 100) for p in (1, 5, 10)}}


def theory_markdown(t):
    d = t["datagramas_por_imagem"]
    out = [f"{t['imagens']} imagens; fragmentos IP por imagem (k) {t['k_ip_medio']:.2f}; fragmentos RTP (n) "
           f"{t['n_medio']:.2f}; datagramas por imagem: base {d['base']:.0f}, fragment {d['fragment']:.2f}, "
           f"fragment+fec {d['fragment+fec']:.2f}.", "",
           "| perdas de pacotes | base: imagens perdidas | fragment | fragment+fec | recuperadas (fec) |",
           "|---|---|---|---|---|"]
    out += [f"| {p} % | {v['base']:.1%} | {v['fragment']:.1%} | {v['fragment+fec']:.1%} | {v['recuperadas']:.1%} |"
            for p, v in t["perdas"].items()]
    return "\n".join(out)


# -- medição ----------------------------------------------------------

def _flow_of(status, node):
    for f in (status or {}).get("flows", []):
        if f.get("origin") == SERVER and f.get("flow") == FLOW:
            return f
    raise MeasureError(f"{node} não tem o fluxo {SERVER}:{FLOW} no estado")


def snapshot(orch, clock=time.time):
    """Fotografia do que se mede: os dois clientes e os datagramas enviados pelo S1."""
    snap = {}
    for node in (TREATED, CONTROL, SERVER):
        status = orch.read_status(node)
        if not status or clock() - status.get("ts", 0) > FRESH_AFTER:
            raise MeasureError(f"o estado do {node} não está a ser atualizado")
        if node == SERVER:
            snap[node] = {"ts": status["ts"], "forwarded": (status.get("data") or {}).get("forwarded")}
        else:
            snap[node] = {**_flow_of(status, node), "ts": status["ts"]}
    return snap


def _delta(first, last, key):
    a, b = first.get(key), last.get(key)
    return None if a is None or b is None else b - a


def _pct(part, whole):
    return None if part is None or not whole else round(100 * part / whole, 3)


def _average(samples, key):
    values = [s[TREATED][key] for s in samples if s[TREATED].get(key) is not None]
    return round(statistics.mean(values), 3) if values else None


def metrics(samples):
    """Métricas de uma janela a partir das fotografias (a primeira e a última dão as diferenças)."""
    first, last = samples[0], samples[-1]
    a, b = first[TREATED], last[TREATED]
    c, d = first[CONTROL], last[CONTROL]
    seconds, control_seconds = b["ts"] - a["ts"], d["ts"] - c["ts"]
    if seconds <= 0 or control_seconds <= 0:
        raise MeasureError("o estado não avançou durante a janela")
    received, lost = _delta(a, b, "received"), _delta(a, b, "lost")
    control_received, control_lost = _delta(c, d, "received"), _delta(c, d, "lost")
    emitted_rate = (control_received + control_lost) / control_seconds   # o C2 não tem netem
    if received < 0 or control_received < 0:
        raise MeasureError("os contadores recomeçaram a meio da janela (um cliente reiniciou?)")
    control_rate = control_received / control_seconds
    if control_rate < CONTROL_MIN_RATE or (_pct(control_lost, control_received + control_lost) or 0) > CONTROL_MAX_LOSS:
        raise MeasureError(f"repetição inválida: o {CONTROL} (sem netem) recebeu {control_rate:.1f} img/s")
    packets, packets_lost = _delta(a, b, "packets"), _delta(a, b, "packets_lost")
    server, datagrams = first[SERVER], _delta(first[SERVER], last[SERVER], "forwarded")
    server_seconds = last[SERVER]["ts"] - server["ts"]
    per_image = None
    if datagrams is not None and server_seconds > 0 and emitted_rate > 0:
        per_image = round(datagrams / server_seconds / emitted_rate, 3)
    return {
        "segundos": round(seconds, 2), "recebidas": received, "perdidas": lost, "tardias": _delta(a, b, "late"),
        "img_perdidas_pct": _pct(lost, received + lost),
        "nao_entregues_pct": round(max(0.0, 100 * (1 - received / seconds / emitted_rate)), 3) if emitted_rate else None,
        "img_s": round(received / seconds, 3), "recuperadas": _delta(a, b, "recovered"),
        "incompletas": _delta(a, b, "incomplete"), "pacotes": packets, "pacotes_perdidos": packets_lost,
        "pacotes_perdidos_pct": None if packets is None or packets_lost is None else _pct(packets_lost,
                                                                                         packets + packets_lost),
        "jitter_ms": _average(samples[1:], "jitter_ms"),
        "display_jitter_ms": _average(samples[1:], "display_jitter_ms"),
        "playout_ms": _average(samples[1:], "playout_ms"), "mode": b.get("mode"),
        "c2_perdidas_pct": _pct(control_lost, control_received + control_lost),
        "c2_img_s": round(control_received / control_seconds, 3), "datagramas_por_imagem": per_image,
    }


def check_mode(stream, mode):
    """O modo que o recetor viu tem de ser o que se pediu (senão as opções não chegaram ao servidor)."""
    options = parse_stream(stream)
    expected = "frag+fec" if options.get("fec") else "frag" if "fragment" in options else "jpeg"
    if mode is not None and mode != expected:
        raise MeasureError(f"o {TREATED} recebeu em modo {mode!r} e pediu-se {expected!r}")


# -- execução no CORE -------------------------------------------------

def stop_all(orch):
    """Pára os nós e espera que os processos saiam (senão o relançamento encontrava as portas ocupadas)."""
    orch.down()
    for spec in orch.plan.nodes.values():
        try:
            orch.backend.wait_gone(spec)
        except BackendError:
            orch.backend.signal(spec, "KILL")
            orch.backend.wait_gone(spec)


def clear_netem(orch, router, iface):
    """Tira o netem e confirma que saiu."""
    orch.netem_clear(router, iface)
    rc, out = orch.backend.execute(router, ["tc", "qdisc", "show", "dev", iface])
    if rc == 0 and "netem" in out:
        raise BackendError(f"o netem ficou em {router}:{iface}; tira-o à mão: tc qdisc del dev {iface} root")


def wait_receiving(orch, sleep=time.sleep, clock=time.time, timeout=READY_TIMEOUT):
    end = clock() + timeout
    while True:
        try:
            snap = snapshot(orch, clock)
            if all(snap[c].get("rate", 0) >= 5 and not snap[c].get("stalled") for c in (TREATED, CONTROL)):
                return
        except MeasureError:
            pass
        if clock() > end:
            raise MeasureError(f"os clientes não começaram a receber em {timeout:.0f} s")
        sleep(1.0)


def run_rep(orch, trial, interface, warmup, window, sleep=time.sleep, clock=time.time):
    """Uma repetição de um caso; o netem é sempre retirado no fim."""
    router, iface = interface
    stop_all(orch)
    early = "delay" in trial["netem"]   # o playout ancora no arranque: o atraso tem de já lá estar
    try:
        if early:
            orch.netem(router, iface, **trial["netem"])
        orch.up(stream=parse_stream(trial["stream"]))
        wait_receiving(orch, sleep, clock)
        if not early:
            orch.netem(router, iface, **trial["netem"])
        sleep(warmup)
        samples = [snapshot(orch, clock)]
        end = clock() + window
        while clock() < end:
            sleep(min(1.0, max(0.0, end - clock())))
            samples.append(snapshot(orch, clock))
        result = metrics(samples)
        check_mode(trial["stream"], result["mode"])
        return result
    finally:
        clear_netem(orch, router, iface)


class Store:
    """``resultados.json`` e ``resultados.md``, reescritos (de forma atómica) a cada repetição."""

    def __init__(self, directory, fresh=False, theory_data=None):
        self.directory = directory
        self.json_path = os.path.join(directory, "resultados.json")
        self.md_path = os.path.join(directory, "resultados.md")
        self.data = {"cenario": SCENARIO, "teoria": theory_data, "ensaios": {}}
        if os.path.exists(self.json_path):
            if fresh:
                os.replace(self.json_path, self.json_path + f".{int(time.time())}.bak")
            else:
                try:
                    with open(self.json_path) as f:
                        self.data["ensaios"] = json.load(f)["ensaios"]
                except (OSError, ValueError, KeyError) as exc:
                    raise MeasureError(f"{self.json_path} está ilegível ({exc}); usa --novo") from None

    def done(self, trial, rep, warmup, window):
        entry = self.data["ensaios"].get(trial["id"], {})
        return any(r["rep"] == rep and "erro" not in r and r.get("janela") == window and r.get("aquecimento") == warmup
                   for r in entry.get("reps", []))

    def add(self, trial, result):
        entry = self.data["ensaios"].setdefault(trial["id"], {})
        entry.update({k: trial[k] for k in ("ensaio", "config", "stream", "condition", "netem")})
        entry["reps"] = sorted([r for r in entry.get("reps", []) if r["rep"] != result["rep"]] + [result],
                               key=lambda r: r["rep"])
        self.save()

    def save(self):
        os.makedirs(self.directory, exist_ok=True)
        for path, text in ((self.json_path, json.dumps(self.data, ensure_ascii=False, indent=1)),
                           (self.md_path, markdown(self.data))):
            with open(path + ".tmp", "w") as f:
                f.write(text)
            os.replace(path + ".tmp", path)


def summary(reps, key):
    """(mín, média, máx) de uma métrica nas repetições válidas, ou None."""
    values = [r[key] for r in reps if "erro" not in r and r.get(key) is not None]
    return (min(values), statistics.mean(values), max(values)) if values else None


def _cell(value):
    return "–" if value is None else " / ".join(f"{v:.2f}".rstrip("0").rstrip(".") for v in value)


def markdown(data):
    out = [f"# Extras de streaming no CORE ({data['cenario']})", "",
           f"Cliente tratado {TREATED}, controlo {CONTROL}; netem só na interface do router virada ao {TREATED}. "
           "Cada célula: mínimo / média / máximo das repetições.", ""]
    if data.get("teoria"):
        out += ["## Teoria (perdas independentes, tamanhos reais das imagens)", "",
                theory_markdown(data["teoria"]), ""]
    titles = {"E1": "E1: perdas", "E2": "E2: playout com atraso e jitter", "E3": "E3: combinado"}
    for ensaio, title in titles.items():
        rows = [e for e in data["ensaios"].values() if e["ensaio"] == ensaio]
        if not rows:
            continue
        cols = COLUMNS[ensaio]
        out += [f"## {title}", "", "| condição | configuração | n | " + " | ".join(c[1] for c in cols) + " |",
                "|---" * (len(cols) + 3) + "|"]
        for e in sorted(rows, key=lambda e: e["condition"]):   # estável: mantém a ordem das configurações
            valid = sum("erro" not in r for r in e["reps"])
            out.append(f"| {e['condition']} | {e['config']} | {valid} | "
                       + " | ".join(_cell(summary(e["reps"], key)) for key, _ in cols) + " |")
        errors = [f"- {e['condition']} {e['config']} rep. {r['rep']}: {r['erro']}" for e in rows for r in e["reps"]
                  if "erro" in r]
        out += [""] + (errors + [""] if errors else [])
    return "\n".join(out)


def run_measurements(orch, trials, store, interface, warmup=WARMUP, window=WINDOW, sleep=time.sleep,
                     clock=time.time, say=print):
    """Corre o que falta; devolve o número de repetições com erro. Pára os nós e limpa o netem no fim."""
    errors = 0
    try:
        for trial in trials:
            for rep in range(1, trial["reps"] + 1):
                if store.done(trial, rep, warmup, window):
                    say(f"{trial['id']} {rep}/{trial['reps']}: já feito")
                    continue
                say(f"{trial['id']} {rep}/{trial['reps']}: a medir…")
                entry = {"rep": rep, "janela": window, "aquecimento": warmup, "t": round(clock())}
                try:
                    entry.update(run_rep(orch, trial, interface, warmup, window, sleep, clock))
                except (MeasureError, BackendError) as exc:
                    errors += 1
                    entry["erro"] = str(exc)
                    say(f"  erro: {exc}")
                store.add(trial, entry)
    finally:
        try:
            clear_netem(orch, *interface)
        finally:
            stop_all(orch)
    return errors


def dry_run(plan, trials, interface, theory_data, warmup, window, say=print):
    router, iface = interface
    say(f"interface virada ao {TREATED}: {router}:{iface}\n")
    for t in trials:
        options = parse_stream(t["stream"])
        say(f"{t['id']}  ×{t['reps']}  ottctl up {plan.name} --backend core"
            + (f" --stream {t['stream']}" if options else "") + f"  | {router}: "
            + " ".join(netem_command(iface, **t["netem"])))
    total = sum(t["reps"] for t in trials)
    say(f"\n{total} repetições; pelo menos {total * (warmup + window) / 60:.0f} min (mais os relançamentos)\n")
    say(theory_markdown(theory_data))


def parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--only", help="ensaios ou casos, separados por vírgulas (ex.: E1 ou E2/adaptativo)")
    p.add_argument("--repeticoes", type=int, default=REPEATS, help=f"por caso (E3: no máximo {E3_REPEATS})")
    p.add_argument("--aquecimento", type=float, default=WARMUP, metavar="S")
    p.add_argument("--janela", type=float, default=WINDOW, metavar="S")
    p.add_argument("--session", type=int, help="sessão do CORE")
    p.add_argument("--saida", default=OUTPUT, help="pasta dos resultados")
    p.add_argument("--novo", action="store_true", help="recomeça (guarda o JSON anterior como .bak)")
    p.add_argument("--dry-run", action="store_true", help="só mostra o plano e a teoria")
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    if args.repeticoes < 1 or args.janela <= 0 or args.aquecimento < 0:
        print("medir_extras: repetições, janela e aquecimento têm de ser positivos", file=sys.stderr)
        return 2
    try:
        plan = load_plan(SCENARIO)
        trials = select_trials(build_trials(args.repeticoes), args.only)
        interface = find_interface(plan)
        theory_data = theory_table(*packet_counts(movie_frames(plan.video_of(FLOW) or MOVIE)))
        if args.dry_run:
            dry_run(plan, trials, interface, theory_data, args.aquecimento, args.janela)
            return 0
        store = Store(args.saida, args.novo, theory_data)
        orch = build(SCENARIO, "core", args.session)
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))   # para o ``finally`` correr e limpar o netem
        errors = run_measurements(orch, trials, store, interface, args.aquecimento, args.janela)
        print(f"resultados em {store.md_path}")
        return 1 if errors else 0
    except (MeasureError, BackendError, PlanError) as exc:
        print(f"medir_extras: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("medir_extras: interrompido (o que já foi medido está gravado)", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
