# ESR TP2 – Serviço Over the Top para entrega de multimédia

Overlay aplicacional em Python 3, só com a biblioteca standard (a janela de vídeo, `--gui`, precisa do Pillow:
`python3-pil.imagetk`). O relatório é entregue à parte, em PDF.

## Estrutura

| Caminho | Conteúdo | Etapa |
|---|---|---|
| `src/ott/protocol.py` | formato das mensagens (JSON com prefixo de tamanho, TCP) e tipos | todas |
| `src/ott/node.py` | `OverlayNode`: ligações aos vizinhos, HELLO, keepalive, RTT, eventos up/down, substitutos, handlers | 1 |
| `src/ott/bootstrapper.py` | serviço que devolve os vizinhos (e substitutos) de cada nó a partir de um ficheiro | 1 |
| `src/ott/cli.py` | comando `ott` | 1 |
| `src/ott/routing.py` | tabela de rotas: anúncios, escolha do montante (latência acumulada), subscrições agregadas, `WITHDRAW`, tempo de vida | 2 |
| `src/ott/subscriptions.py` | subscrições locais: servidor fixo ou escolha do servidor mais perto com failover | 2 |
| `src/ott/routetest.py` | `ROUTE_TEST`: o servidor testa os percursos e cada nó regista o caminho acumulado (`ott --route-test S`) | 3 |
| `src/ott/forwarding.py` | encaminhamento UDP pelos ramos ativos da árvore overlay (RPF estrito) | 2 |
| `src/ott/live.py` | vista compacta na consola (`ott --live`): bloco fixo com recebidos, origem (vizinho e saltos), destinos e trocas de cada fluxo | apoio aos testes |
| `src/ott/status.py` | estado de um nó em JSON (`ott --status-file`): vizinhos, tabela de rotas, fluxos e eventos relevantes | apoio aos testes |
| `src/ott/ctl/`, `bin/ottctl` | orquestração dos cenários 1–5 (lançar nós, falhas, atrasos, obstáculos nos troços, subscrições dos clientes), testes automáticos G/N (qualquer cenário) e A/B/C (cenário 4) e painel web com vídeo, caminhos (`ROUTE_TEST`), escolha de filmes e demonstração guiada; `make dashboard` (CORE) | apoio aos testes |
| `src/ott/streaming/` | pacotes de vídeo (cabeçalho origem/fluxo/salto + RTP), emissor MJPEG e recetor UDP; `fragment.py` (fragmentos e paridade XOR) e `playout.py` (buffer de playout) | 2/4 |
| `src/ott/feedback.py` | `RECEIVER_REPORT`: relatórios do recetor, salto a salto até ao servidor (`ott --receiver-report S`; opcional) | extra |
| `tools/medir_extras.py` | medições dos extras de streaming no CORE (cenário 2) | apoio aos testes |
| `videos/`, `tools/gerar_video_teste.py` | um vídeo MJPEG diferente por fluxo (`filme_b`, `filme_c`, `filme_d`; o `filme_a` é o filme real) para ver de que servidor vem cada janela do painel | apoio aos testes |
| `progex/movie.Mjpeg` | o vídeo do código de apoio do livro (Kurose), usado como `filme_a` | 4 |
| `topologies/` | cenários 1–5 (`.json` do overlay, `.xml` do CORE e `.plano.json` do `ottctl`); `aplicar_frr.py` repõe a config do FRR; `gerar_cenario2.py`, `gerar_cenario4.py` e `gerar_cenario5.py` geram os cenários 2, 4 e 5 | – |
| `topologies/caminhos_ip.py`, `topologies/cenario3.custos.json` | prevê o caminho IP de cada ligação overlay a partir do XML e assinala empates de custo igual (`make caminhos CEN=cenario3`); os custos OSPF do cenário 3 | – |
| `tests/` | testes automáticos (`make unit`) e `medicoes.py` (tempos do overlay em localhost, 10 repetições) e `medicoes_streaming.py` (atraso por salto, jitter e fragmentação do vídeo) | – |

Etapa 3 (teste dos percursos): `ott --publish-flow filme_a --route-test 5` faz o servidor enviar um `ROUTE_TEST` por
fluxo a cada 5 s pelos ramos ativos; cada nó regista no log, por exemplo,
`ROUTE_TEST S1:filme_a #4 caminho S1>O2>C1 (2 saltos): entregue ao cliente local` (formato das mensagens no relatório).

## Interface do nó

```python
node.register_handler("ANNOUNCE", fn)      # fn(node, neighbor_id, msg)
node.send(neighbor_id, make_msg(...))      # unicast a um vizinho
node.broadcast(msg, exclude={origem})      # inundação controlada
node.neighbor_ids()                        # vizinhos ativos
node.on_neighbor_up(fn)                    # fn(node, id)
node.on_neighbor_down(fn)                  # fn(node, id)
node.rtt(id)                               # RTT em segundos (média móvel) ou None
```

## Utilização

```sh
./bin/ott --serve topologies/cenario1.json -i S1      # servidor + bootstrapper
./bin/ott -i O2 -b 10.0.0.10                          # nó que se regista no bootstrapper
./bin/ott -i C1 10.0.0.11 10.0.0.12                   # estratégia 1: vizinhos manuais
./bin/ott --serve topologies/cenario1.json -i S1 \
    --publish-flow filme_a --stats 2                  # anunciar e emitir um fluxo
./bin/ott -i C1 -b 10.0.0.10 --subscribe S1:filme_a --stats 2  # receber o fluxo
```

Opções úteis: `--min-neighbors X` (pede substitutos se ficar com menos de X vizinhos),
`--stats S` (vizinhos, RTT e estatísticas UDP), `--live [S]` (bloco fixo redesenhado a cada S s, 2 por omissão: por fluxo, recebidos, ritmo, perdidos, vizinho de onde vem com saltos e latência, destinos e última troca), `--log-dir PASTA` (grava o log em `PASTA/ott-<ID>.log`), `--log-traffic` (ao sair um vizinho, pacotes recebidos/perdidos por fluxo e de/para que vizinhos, em vez dos logs de rotas), `--publish-flow ID[=VIDEO]` (pode repetir-se; cada fluxo pode ter o seu ficheiro MJPEG, p.ex. `filme_b=/tmp/b.Mjpeg`; `tools/gerar_video_teste.py` gera um segundo vídeo de teste) e `--gui` (janela com o vídeo do primeiro `--subscribe`),
`--subscribe SERVIDOR:FLUXO` (pode repetir-se; só `--subscribe FLUXO` escolhe o servidor mais perto entre os que
publicam esse fluxo e passa para outro se esse deixar de ter caminho), `--video FICHEIRO`, `--fps N`,
`--announce-interval S` (5 s; usar o mesmo em todos os nós) e `--route-ttl S` (esquecer
caminhos sem anúncios há S segundos; por omissão 6 × o intervalo).
Todos os nós do caminho overlay têm de executar `ott`; os dados usam UDP na porta 6000,
enquanto o controlo das ligações e subscrições usa TCP na porta 5000. `Ctrl-C` desativa as
subscrições locais antes de fechar o nó.

Os ids dos nós têm de existir no ficheiro de topologia (estratégia 2).

## Cenários, testes automáticos e painel (`ottctl`)

Com o XML do cenário aberto e iniciado no CORE (`--backend core`), ou em localhost (`--backend local`):

```sh
./bin/ottctl up cenario2 --backend core       # lança os nós
./bin/ottctl status cenario2                  # nós, vizinhos, rotas e fluxos
./bin/ottctl routes cenario2 O1               # tabela de rotas de um nó
./bin/ottctl test cenario2                    # testes automáticos
./bin/ottctl dashboard cenario2 --backend core  # painel web em http://127.0.0.1:8080
./bin/ottctl down cenario2                    # pára os nós
```

`./bin/ottctl --help` lista os restantes comandos (falhas, atrasos, subscrições).

## Extras de streaming (opcionais)

Todos desligados por omissão; sem eles cada imagem segue num só pacote RTP e é mostrada logo que chega.

| Opção do `ott` | Onde | Efeito |
|---|---|---|
| `--fragment [N]` | servidor (`--publish-flow`) | parte cada imagem em fragmentos de `N` bytes (64 a 1400; 1400 por omissão) |
| `--fec` | servidor | junta um pacote de paridade XOR a cada imagem (implica `--fragment`); repõe um fragmento perdido por imagem |
| `--playout adaptive\|MS` | cliente (`--subscribe`) | mostra cada imagem no seu instante de playout, com atraso adaptativo ou fixo (até 2000 ms) |
| `--playout-k K` | cliente | desvios usados no atraso adaptativo (4 por omissão) |
| `--receiver-report S` | cliente | envia ao servidor, pelo caminho inverso, um relatório de cada fluxo a cada `S` segundos (0 = não envia) |

```sh
./bin/ott --serve topologies/cenario1.json -i S1 --publish-flow filme_a --fec
./bin/ott -i C1 -b 10.0.0.10 --subscribe S1:filme_a --playout adaptive --receiver-report 5 --stats 2
```

Os nós intermédios reenviam os fragmentos sem os interpretar. Para usar `--receiver-report`, todos os nós do caminho têm de
ser desta versão: um nó sem o tipo `RECEIVER_REPORT` fecha a ligação ao recebê-lo. Os formatos estão no relatório.

Com o `ottctl`: `./bin/ottctl up cenario2 --backend core --stream fragment,fec,playout=adaptive,rr=5`.
Para medir: `python3 tools/medir_extras.py` (`--dry-run` mostra o plano sem o CORE).

## Streaming isolado (sem overlay)

Servidor e cliente de vídeo diretamente por UDP, para testar o plano de dados.
O cliente pode arrancar antes ou depois do servidor; o vídeo repete em ciclo
(`--once` para parar no fim). Para enviar e receber através do overlay, usa as opções
`--publish-flow` e `--subscribe` de `ott`, não estes comandos isolados.

```sh
PYTHONPATH=src python3 -m ott.streaming.client --origin S1 --flow filme_a --port 6000   # janela
PYTHONPATH=src python3 -m ott.streaming.server --origin S1 --flow filme_a \
    --video progex/movie.Mjpeg --to 127.0.0.1:6000
```

`--no-gui` no cliente mostra só as estatísticas (recebidos, perdidos, descartados, jitter). Estes comandos também aceitam
`--fragment [N]` e `--fec` (servidor) e `--playout adaptive|MS` e `--playout-k K` (cliente).
Formato dos pacotes: ver `src/ott/streaming/rtp.py`.

## Testes

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -t .
```
