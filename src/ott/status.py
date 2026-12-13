"""Estado de um nó em JSON, para as ferramentas de teste (``ottctl`` e o painel web).

Com ``ott --status-file CAMINHO`` um :class:`StatusWriter` reescreve, de segundo a segundo (por omissão), um ficheiro
com o que interessa saber de um nó: vizinhos e RTT, **tabela de rotas**, fluxos recebidos, contadores do plano de
dados e uma lista curta de **eventos relevantes** (vizinho que cai ou volta, rota nova, montante que muda, rota sem
caminho, fluxo que pára ou volta). Os nós do CORE partilham o sistema de ficheiros do anfitrião, por isso o painel lê
estes ficheiros sem precisar de rede.

Só lê: usa a API pública do nó e olha para a tabela de rotas sem a alterar. Os eventos de rotas e de fluxos saem de
comparar fotografias sucessivas, por isso duas mudanças dentro do mesmo intervalo contam como uma só.

``reports`` são os relatórios do recetor (D46) que chegaram a este nó, ou seja, só há no servidor do fluxo: o último
de cada (fluxo, cliente), com ``age_s`` segundos desde a receção.
"""
import json
import logging
import math
import os
import threading
import time
from collections import deque

log = logging.getLogger("ott.status")

STALL_AFTER = 2.0   # segundos sem imagens novas para dar um fluxo como parado
GAP_MIN = 1.0       # interrupção mínima (s) que se regista quando o fluxo volta sem ter chegado a "parar"


def _num(value):
    """Números finitos como estão; infinito ou NaN como None (o JSON não os representa)."""
    return value if isinstance(value, (int, float)) and math.isfinite(value) else None


class StatusWriter:
    """Escreve o estado de um nó num ficheiro JSON e mantém os seus eventos recentes."""

    def __init__(self, path, node, routing_table, forwarder=None, receivers=None, published=(),
                 subscriptions=None, interval=1.0, max_events=200, route_tester=None, report_relay=None):
        self.path = path
        self.route_tester = route_tester   # RouteTester (Etapa 3), opcional
        self._prev_test_paths = {}
        self.report_relay = report_relay   # ReportRelay (D46), opcional
        self.node = node
        self.table = routing_table
        self.forwarder = forwarder
        self.receivers = receivers if receivers is not None else {}
        self.published = list(published)
        self.phase = "a correr"   # "a registar" enquanto espera pelo bootstrapper
        self.subscriptions = subscriptions or (lambda: ([], []))   # () -> (pendentes, ativas)
        self.interval = interval
        self.started = time.time()
        self.events = deque(maxlen=max_events)
        self._prev_routes = None
        self._prev_flows = {}
        self._rates = {}
        self._last = None
        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.Lock()

    def _route_tests(self):
        """Último ``ROUTE_TEST`` por (servidor, fluxo); regista um evento quando o caminho muda."""
        tester = self.route_tester
        if tester is None:
            return []
        latest = {}
        for result in list(tester.results):    # por ordem: o último de cada chave fica
            latest[(result.server_id, result.flow)] = result
        out = []
        for (origin, flow), r in sorted(latest.items()):
            path = ">".join(r.path)
            if self._prev_test_paths.get((origin, flow)) != path:
                self._prev_test_paths[(origin, flow)] = path
                self.event("route_test", f"ROUTE_TEST {origin}:{flow}: caminho {path} ({r.hops} saltos)",
                           route=f"{origin}:{flow}")
            out.append({"origin": origin, "flow": flow, "seq": r.seq, "path": list(r.path),
                        "hops": r.hops, "delivered": r.delivered,
                        "forwarded_to": list(r.forwarded_to), "t": round(r.at, 3)})
        return out

    def _reports(self):
        """Último ``RECEIVER_REPORT`` de cada (fluxo, cliente)."""
        if self.report_relay is None:
            return []
        now = time.monotonic()
        return [{"origin": r["server_id"], "flow": flow, "client": client,
                 "loss_pct": round(r["fraction_lost"] * 100, 2), "lost": r["lost"],
                 "jitter_ms": _num(round(r["jitter"] * 1000, 2)), "frames": r.get("frames"),
                 "frames_lost": r.get("frames_lost"), "recovered": r.get("recovered"),
                 "hops": r["hops"], "age_s": round(now - r["t"], 1)}
                for (flow, client), r in sorted(self.report_relay.latest().items())]

    def bind(self, forwarder=None, receivers=None, published=None, subscriptions=None):
        """Liga o que só existe depois do registo no bootstrapper (plano de dados, fluxos)."""
        if forwarder is not None:
            self.forwarder = forwarder
        if receivers is not None:
            self.receivers = receivers
        if published is not None:
            self.published = list(published)
        if subscriptions is not None:
            self.subscriptions = subscriptions

    # -- eventos -------------------------------------------------------

    def event(self, kind, text, **extra):
        """Regista um evento (instante, tipo e texto curto)."""
        with self._lock:
            self.events.append({"t": round(time.time(), 3), "kind": kind, "text": text, **extra})

    def _on_up(self, _node, neighbor):
        self.event("vizinho_up", f"vizinho {neighbor} ligado", peer=neighbor)

    def _on_down(self, _node, neighbor):
        self.event("vizinho_down", f"vizinho {neighbor} desligado", peer=neighbor)

    # -- fotografias ---------------------------------------------------

    def _routes(self):
        lock = getattr(self.table, "_lock", None)
        routes = {}
        now = time.monotonic()
        for _ in range(3):   # a tabela pode mudar enquanto a copiamos
            try:
                if lock is not None:
                    with lock:
                        entries = list(self.table.routes.values())
                else:
                    entries = list(self.table.routes.values())
                break
            except RuntimeError:
                continue
        else:
            entries = []
        for r in entries:
            routes[(r.origin, r.flow)] = {
                "origin": r.origin, "flow": r.flow, "state": r.state, "upstream": r.upstream,
                "metric": _num(r.metric), "delay_ms": None if _num(r.delay) is None else round(r.delay * 1000, 3),
                "epoch": r.epoch, "destinations": sorted(r.destinations),
                "local_subscribers": sorted(r.local_subscribers),
                "withdrawn": r.withdrawn_at is not None,
                "candidates": {n: {"metric": _num(c.metric),
                                   "delay_ms": None if _num(c.delay) is None else round(c.delay * 1000, 3),
                                   "age": round(now - c.seen_at, 1)} for n, c in sorted(r.candidates.items())},
            }
        return routes

    def _diff_routes(self, routes):
        prev = self._prev_routes
        self._prev_routes = routes
        if prev is None:
            return
        for key, r in routes.items():
            name = f"{key[0]}:{key[1]}"
            old = prev.get(key)
            if old is None:
                self.event("rota_nova", f"rota nova {name} via {r['upstream'] or 'origem'} "
                           f"({r['metric'] if r['metric'] is not None else '?'} saltos)", route=name)
                continue
            if r["upstream"] != old["upstream"]:
                if r["upstream"] is None:
                    self.event("rota_perdida", f"{name}: sem caminho (montante {old['upstream']} perdido)", route=name)
                elif old["upstream"] is None:
                    self.event("rota_recuperada", f"{name}: caminho recuperado via {r['upstream']}", route=name)
                else:
                    self.event("montante", f"{name}: montante {old['upstream']} → {r['upstream']}", route=name)
            if r["state"] != old["state"]:
                self.event("rota_estado", f"{name}: {old['state']} → {r['state']}", route=name)
            added = sorted(set(r["destinations"]) - set(old["destinations"]))
            removed = sorted(set(old["destinations"]) - set(r["destinations"]))
            if added or removed:
                parts = [f"+{n}" for n in added] + [f"-{n}" for n in removed]
                self.event("ramo", f"{name}: ramos a jusante {' '.join(parts)}", route=name)
            if r["withdrawn"] and not old["withdrawn"]:
                self.event("withdraw", f"{name}: rota retirada (WITHDRAW)", route=name)
        for key in prev.keys() - routes.keys():
            self.event("rota_esquecida", f"rota {key[0]}:{key[1]} esquecida", route=f"{key[0]}:{key[1]}")

    def _flows(self, now):
        _pending, active = self.subscriptions()
        active = {tuple(k) for k in active}
        flows = []
        receivers = self.receivers() if callable(self.receivers) else self.receivers
        for (origin, flow), rx in sorted(receivers.items()):
            st = rx.stats
            name = f"{origin}:{flow}"
            prev = self._prev_flows.get(name)
            if prev is None:
                prev = {"received": st.received, "t": now, "last_rx": now, "stalled": False, "seen": False}
            rate = 0.0
            if now > prev["t"]:
                rate = (st.received - prev["received"]) / (now - prev["t"])
            if st.received > prev["received"]:
                gap = now - prev["last_rx"]
                if prev["stalled"]:
                    self.event("fluxo_voltou", f"fluxo {name} voltou a chegar (parado {gap:.1f} s)", route=name,
                               gap=round(gap, 1))
                    prev["stalled"] = False
                elif prev["seen"] and gap >= GAP_MIN:
                    self.event("fluxo_lacuna", f"fluxo {name}: interrupção de {gap:.1f} s", route=name, gap=round(gap, 1))
                prev["last_rx"] = now
                prev["seen"] = True
            elif (name in {f"{a}:{b}" for a, b in active} and prev["seen"] and not prev["stalled"]
                  and now - prev["last_rx"] >= STALL_AFTER):
                self.event("fluxo_parou", f"fluxo {name} parou de chegar", route=name)
                prev["stalled"] = True
            prev["received"], prev["t"] = st.received, now
            self._prev_flows[name] = prev
            flows.append({"origin": origin, "flow": flow, "active": (origin, flow) in active,
                          "received": st.received, "lost": st.lost, "late": st.late,
                          "loss_pct": round(st.loss_ratio() * 100, 2), "jitter_ms": round(st.jitter * 1000, 2),
                          "restarts": st.restarts, "rate": round(rate, 1),
                          "idle_s": round(now - prev["last_rx"], 1), "stalled": prev["stalled"],
                          "subscription": getattr(rx, "subscription", None),
                          **self._extra_stats(st)})
        return flows

    @staticmethod
    def _extra_stats(st):
        """Campos por pacote, da paridade e do playout (``ReceiverStats``)."""
        ratio = getattr(st, "packet_loss_ratio", None)
        return {"packets": getattr(st, "packets", 0), "packets_lost": getattr(st, "packets_lost", 0),
                "packet_loss_pct": round(ratio() * 100, 2) if ratio else 0.0,
                "recovered": getattr(st, "recovered", 0), "incomplete": getattr(st, "incomplete", 0),
                "display_jitter_ms": round(getattr(st, "display_jitter", 0.0) * 1000, 2),
                "playout_ms": round(getattr(st, "playout_delay", 0.0) * 1000, 2),
                "mode": getattr(st, "mode", "jpeg")}

    def snapshot(self):
        """Devolve o estado atual do nó como dicionário (serializável em JSON)."""
        now = time.time()
        routes = self._routes()
        self._diff_routes(routes)
        rtts = self.node.rtts()
        neighbors = [{"id": n, "rtt_ms": None if rtts.get(n) is None else round(rtts[n] * 1000, 2)}
                     for n in self.node.neighbor_ids()]
        data = None
        if self.forwarder is not None:
            f = self.forwarder
            prev = self._rates.get("data")
            rate = {"received": 0.0, "forwarded": 0.0}
            if prev and now > prev["t"]:
                rate = {"received": round((f.received - prev["received"]) / (now - prev["t"]), 1),
                        "forwarded": round((f.forwarded - prev["forwarded"]) / (now - prev["t"]), 1)}
            self._rates["data"] = {"t": now, "received": f.received, "forwarded": f.forwarded}
            data = {"received": f.received, "forwarded": f.forwarded, "dropped": f.dropped,
                    "rpf_dropped": f.rpf_dropped, "received_rate": rate["received"],
                    "forwarded_rate": rate["forwarded"]}
        service = getattr(self.node, "bootstrap_service", None)
        pending, active = self.subscriptions()
        flows = self._flows(now)   # antes de copiar os eventos: gera os eventos dos fluxos desta fotografia
        route_tests = self._route_tests()
        with self._lock:
            events = list(self.events)
        return {
            "node": self.node.id, "online": True, "phase": self.phase, "ts": round(now, 3),
            "started": round(self.started, 3),
            "pid": os.getpid(), "port": self.node.port,
            "bootstrapper": sorted(service.registered) if service is not None else None,
            "neighbors": neighbors,
            "published": self.published,
            "subscriptions": {"pending": sorted(f"{a}:{b}" for a, b in pending),
                              "active": sorted(f"{a}:{b}" for a, b in active)},
            "routes": sorted(routes.values(), key=lambda r: (r["origin"], r["flow"])),
            "flows": flows,
            "route_tests": route_tests,
            "reports": self._reports(),
            "data": data,
            "events": events,
        }

    # -- escrita -------------------------------------------------------

    def write(self, snapshot=None):
        """Escreve o ficheiro de forma atómica (escreve num temporário e renomeia)."""
        snap = snapshot if snapshot is not None else self.snapshot()
        self._last = snap
        tmp = f"{self.path}.tmp{os.getpid()}"
        with open(tmp, "w") as f:
            json.dump(snap, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, self.path)

    def _run(self):
        while not self._stop.wait(self.interval):
            try:
                self.write()
            except Exception:   # o estado é só para observar: nunca derruba o nó
                log.exception("não foi possível escrever o estado")

    def start(self):
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.node.on_neighbor_up(self._on_up)
        self.node.on_neighbor_down(self._on_down)
        self.event("arranque", f"nó {self.node.id} arrancou")
        try:
            self.write()
        except Exception:
            log.exception("não foi possível escrever o estado")
        self._thread = threading.Thread(target=self._run, name="ott-status", daemon=True)
        self._thread.start()
        return self

    def stop(self):
        """Pára a escrita e deixa um último estado com ``online: false``."""
        self._stop.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=2.0)
        self.event("paragem", f"nó {self.node.id} parou")
        try:
            snap = dict(self._last or {"node": self.node.id})
            snap.update(online=False, ts=round(time.time(), 3))
            with self._lock:
                snap["events"] = list(self.events)
            self.write(snap)
        except Exception:
            log.exception("não foi possível escrever o estado final")
