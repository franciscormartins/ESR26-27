"""Tabelas de texto com o estado de um cenário (para o terminal)."""
import time

HEALTH = {"up": "ligado", "waiting": "à espera do bootstrapper", "off": "por lançar", "stopped": "parado", "dead": "morto", "frozen": "congelado",
          "stale": "sem resposta"}


def _fmt(rows, headers):
    widths = [max(len(str(r[i])) for r in [headers] + rows) for i in range(len(headers))]
    line = "  ".join(f"{{:<{w}}}" for w in widths)
    out = [line.format(*headers), line.format(*("-" * w for w in widths))]
    out += [line.format(*(str(c) for c in r)) for r in rows]
    return "\n".join(out)


def _flow_text(f):
    """Um fluxo recebido; os extras (FEC, playout) só aparecem quando o nó os dá."""
    text = f"{f['origin']}:{f['flow']} {f['rate']:.0f}/s" + (f" perd {f['loss_pct']}%" if f["lost"] else "")
    if f.get("recovered"):
        text += f" recup {f['recovered']}"
    if f.get("playout_ms"):
        text += f" playout {f['playout_ms']:.0f} ms (tard {f.get('late', 0)})"
    return text + (" PAROU" if f["stalled"] else "")


def _render_reports(state):
    """Relatórios do recetor que chegaram a cada servidor (vazio se não houver)."""
    rows = []
    for nid in sorted(state["nodes"]):
        for r in (state["nodes"][nid]["status"] or {}).get("reports") or []:
            rows.append([nid, r.get("flow", "-"), r.get("client", "-")] +
                        ["-" if r.get(k) is None else r[k] for k in
                         ("loss_pct", "lost", "jitter_ms", "frames", "frames_lost", "recovered", "hops", "age_s")])
    if not rows:
        return ""
    return "\n\nRelatórios do recetor\n" + _fmt(rows, ["servidor", "fluxo", "cliente", "perdas %", "pacotes perd.",
                                                         "jitter ms", "imagens", "imag. perd.", "recup.", "saltos",
                                                         "há s"])


def render_status(state):
    """Uma linha por nó: estado, vizinhos com RTT, rotas ativas e fluxos."""
    rows = []
    for nid in sorted(state["nodes"], key=lambda n: (state["nodes"][n]["role"] != "servidor", n)):
        n = state["nodes"][nid]
        st = n["status"] or {}
        neigh = " ".join(f"{x['id']}({x['rtt_ms']:.1f})" if x["rtt_ms"] is not None else f"{x['id']}(?)"
                         for x in st.get("neighbors", []))
        routes = ", ".join(f"{r['origin']}:{r['flow']}←{r['upstream'] or 'origem'}"
                           for r in st.get("routes", []) if r["state"] == "ativa")
        flows = ", ".join(_flow_text(f) for f in st.get("flows", []) if f["active"])
        rows.append([nid, n["core"] if n["core"] != nid else "", n["role"], HEALTH.get(n["health"], n["health"]),
                     neigh or "-", routes or "-", flows or "-"])
    head = f"{state['scenario']} ({state['backend']})  {time.strftime('%H:%M:%S', time.localtime(state['time']))}"
    if state.get("stream"):
        head += f"  extras: {state['stream']}"
    return (head + "\n" + _fmt(rows, ["nó", "core", "papel", "estado", "vizinhos (RTT ms)", "rotas ativas", "fluxos recebidos"])
            + _render_reports(state))


def render_routes(node_id, status):
    if not status:
        return f"{node_id}: sem estado (nó por lançar?)"
    rows = []
    for r in status["routes"]:
        cands = " ".join(f"{n}:{c['metric']:.0f}" + (f"/{c['delay_ms']:.1f}ms" if c["delay_ms"] is not None else "")
                         for n, c in r["candidates"].items() if c["metric"] is not None)
        rows.append([f"{r['origin']}:{r['flow']}", r["upstream"] or "(origem)" if not r["withdrawn"] else "(retirada)",
                     "-" if r["metric"] is None else f"{r['metric']:.0f}",
                     "-" if r["delay_ms"] is None else f"{r['delay_ms']:.1f}", r["state"], r["epoch"],
                     ",".join(r["destinations"]) or "-", ",".join(r["local_subscribers"]) or "-", cands or "-"])
    if not rows:
        return f"{node_id}: sem rotas"
    return f"Tabela de rotas de {node_id}\n" + _fmt(rows, ["fluxo", "montante", "saltos", "atraso ms", "estado", "época",
                                                          "destinos", "local", "candidatos (saltos/atraso)"])


def render_events(events, last=40):
    out = []
    for e in events[-last:]:
        out.append(f"{time.strftime('%H:%M:%S', time.localtime(e['t']))}.{int(e['t'] * 1000) % 1000:03d}  "
                   f"{e['node']:<4} {e['text']}")
    return "\n".join(out) if out else "(sem eventos)"
