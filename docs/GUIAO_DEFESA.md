# Guião geral para a defesa

Este documento explica o trabalho de ponta a ponta, na ordem em que convém contá-lo: o que é cada coisa,
o que acontece desde que um cliente pede um vídeo até ele chegar, o que acontece quando algo corre mal,
porque escolhemos o que escolhemos, e o que dizer (e mostrar) quando o professor pergunta. Os detalhes de
cada mensagem estão em `protocolo.md`, o estado e as decisões numeradas (D1 a D47) em `ESTADO.md`, e o
relatório em `relatorio/main.tex`.

**Como ler.** Se tens 5 minutos: secções 1 e 2. Se tens uma hora: 1 a 7. A secção 11 tem o roteiro de
demonstração e a 12 as perguntas prováveis com resposta curta.

---

## 1. O trabalho em dois minutos

Queremos que muitos clientes vejam o mesmo vídeo sem o servidor ter de enviar uma cópia a cada um. Para
isso pomos nós em vários sistemas terminais (o *overlay*) e fazemos com que sejam eles a copiar o vídeo
perto dos clientes. Cada nó corre o mesmo programa, `ott`.

- **Como os nós se encontram.** Um nó arranca a dizer só quem é o bootstrapper (o servidor). O bootstrapper
  lê um ficheiro escrito à mão e responde com os vizinhos desse nó. O nó liga-se a cada vizinho por TCP.
- **Como se sabe que o vizinho está vivo, e a que distância.** Os vizinhos trocam `PING`/`PONG` de 2 em
  2 segundos. Isso mantém a ligação viva e mede o RTT, que é a nossa métrica.
- **Como cada nó sabe chegar ao servidor.** O servidor anuncia os seus fluxos de 5 em 5 segundos. O anúncio
  atravessa a rede, e cada nó guarda por onde chegou, a que custo, e fica com o caminho de menor latência.
  As rotas ficam *inativas*: existem mas não passa vídeo.
- **Como o cliente pede o vídeo.** O cliente envia um pedido (`ACTIVATE`) ao nó de onde veio o anúncio. Esse
  nó faz o mesmo ao seu, e assim por diante até ao servidor. Cada nó que aceita um pedido fica a saber a
  quem tem de reenviar o vídeo. Se dois clientes têm o início do caminho em comum, o segundo pedido pára
  no primeiro nó que já recebe o vídeo, e a ligação comum leva uma só cópia.
- **Como o vídeo viaja.** O servidor parte o filme em imagens, mete cada uma num pacote RTP e envia-o por UDP
  ao primeiro nó. Cada nó recebe, copia para os seus destinos e envia.
- **O que acontece se algo falhar.** Se um nó cai, o vizinho percebe (ao fim de milissegundos se o TCP fechou,
  6 segundos se não) e muda para outro caminho se houver um que não possa formar um ciclo. Se não houver, avisa
  os nós a jusante, que ficam sem vídeo até o caminho voltar.

Duas escolhas definem o trabalho. A métrica é a **latência acumulada** e não os saltos. E a troca de
caminho tem **histerese** (só troca se o novo for claramente melhor), porque cada troca custa uma falha curta no vídeo.

---

## 2. Quem é quem

### 2.1 Os papéis

Não há três programas. Há um, e o papel vem das opções:

| Papel | Como se obtém | O que faz |
|---|---|---|
| **Servidor** | `--serve ficheiro.json` e `--publish-flow F` | é o bootstrapper, anuncia os fluxos e emite o vídeo quando alguém o pede |
| **Intermédio** | nenhuma das duas | recebe anúncios, escolhe montante, reencaminha anúncios e vídeo |
| **Cliente** | `--subscribe S:F` (e `--gui` se quiser janela) | pede o fluxo, recebe o vídeo, mostra-o |

Um mesmo nó pode ser vários papéis ao mesmo tempo (no cenário 3, o O1 é servidor e nó do overlay).
Dois termos que usamos sempre: **montante** (*upstream*) é o vizinho de onde vem o fluxo, em direção ao
servidor; **destinos a jusante** são os vizinhos a quem reenviamos.

### 2.2 Os módulos de um nó (`src/ott/`)

| Ficheiro | Faz |
|---|---|
| `protocol.py` | formato e validação das mensagens (JSON com prefixo de 4 bytes de tamanho) |
| `node.py` | `OverlayNode`: ligações TCP, HELLO, PING/PONG, RTT, eventos up/down, substitutos |
| `bootstrapper.py` | devolve vizinhos e substitutos a partir do ficheiro de topologia |
| `routing.py` | **o centro**: `RoutingTable`, anúncios, escolha de montante, ACTIVATE/DEACTIVATE, WITHDRAW, tempo de vida |
| `subscriptions.py` | o que o cliente pede e a que servidor (com failover) |
| `forwarding.py` | recebe/envia UDP, replica pelos destinos ativos, RPF |
| `routetest.py` | `ROUTE_TEST`: a mensagem da Etapa 3 |
| `streaming/` | pacote RTP, emissor (`StreamSource`), recetor (`StreamReceiver`, GUI); extras: `fragment.py` e `playout.py` (secção 15) |
| `feedback.py` | extra opcional: relatórios do recetor até ao servidor (`RECEIVER_REPORT`, secção 15) |
| `cli.py` | liga as peças (o comando `ott`) |
| `status.py`, `ctl/` | só para testes e demonstração (`ottctl` e o painel); não são do enunciado |

Portas: **TCP 5000** para o controlo, **UDP 6000** para o vídeo.

### 2.3 Os cenários

| Cenário | O que é | Serve para |
|---|---|---|
| 1 | 4 nós: servidor, intermédio, 2 clientes (ligações diretas) | caminho básico e ramo partilhado |
| 2 | 6 nós: servidor, 3 intermédios, 2 clientes, com routers FRR (D43) | caminhos alternativos, atraso e queda de ligação |
| 3 | Figura 1 do enunciado: 11 nós overlay sobre 10 routers FRR/OSPF | o cenário grande |
| 4 | teia de 13 routers, 2 servidores ligados entre si, réplica | caminhos de custo igual (empates de propósito) |
| 5 | anel O1..O4, 2 servidores, 2 acessos, suplente O7 | **requisito dos dois servidores com dois fluxos distintos**, réplica |

**Cenário 3, nó overlay para nó do CORE:** O1=S1 (servidor), O2=r1, O3=r3, O4=C8, O5=r9, O6=r10, O7=r5,
O8=C2, O9=C4, O10=C6, O11=C7. Os clientes são O4, O8, O9, O10 (filme_a) e O11 (filme_b). A árvore do filme_a
é a da Figura 2 do relatório: `O1 → O2 → {O3 → O4, O7 → {O8, O6 → O9, O5 → O10}}`.

---

## 3. A viagem completa de um pedido

Seguimos um cliente do cenário 3, o O8, que quer o `filme_a` do servidor O1 (S1). O caminho é
`O1 → O2 → O7 → O8`.

### 3.1 Antes de qualquer cliente: o overlay e as rotas inativas

1. **O servidor arranca primeiro** (`ott --serve cenario3.json -i O1 --publish-flow filme_a`). Abre o
   servidor TCP na 5000 e o socket UDP na 6000, e começa a anunciar.
2. **Cada outro nó arranca** (`ott -i O7 -b <IP do O1>`). Envia `REGISTER` ao bootstrapper, que responde
   `NEIGHBORS` com os vizinhos do ficheiro (para o O7: O2, O5, O6, O8). O nó liga-se por TCP a cada um e
   trocam `HELLO`. Se um vizinho ainda não está de pé, o nó volta a tentar de 2 em 2 s. Se dois nós se ligarem
   ao mesmo tempo, fica a ligação do nó de menor id e o outro lado fecha a sua com `BYE reason=duplicate`.
3. **De 2 em 2 s**, cada par de vizinhos troca `PING`/`PONG`. O RTT de cada vizinho entra numa média móvel
   (0,3 da última amostra, 0,7 do que havia).
4. **De 5 em 5 s**, o servidor envia `ANNOUNCE {server_id=O1, flow=filme_a, epoch, metric=0, delay=0}` a todos
   os vizinhos. O O2 recebe, soma ao atraso o custo da ligação (metade do RTT medido), soma 1 aos saltos e
   reenvia a todos menos ao O1. O O7 recebe do O2, e assim por diante.
5. Cada nó guarda um **candidato por vizinho** (época, saltos, atraso) e escolhe o montante. No fim, a tabela
   do O7 tem a linha `filme_a | origem O2 | 2 saltos, ≈1,5 ms | destinos — | estado inativa`.

Nesta fase **não passa vídeo**. O servidor até está a ler o filme e a enviar imagens, mas como a rota dele
não tem destinos, o plano de dados descarta-as (`send` devolve 0 e não conta como enviado).

### 3.2 O cliente pede (a viagem de ida)

1. O O8 arrancou com `--subscribe O1:filme_a`. O `SubscriptionManager` verifica de 0,25 em 0,25 s se já
   existe a rota. Quando existe, chama `RoutingTable.activate`.
2. A tabela do O8 acrescenta um **subscritor local** e, como o fluxo passou de zero para um pedido, envia
   `ACTIVATE {O1, filme_a}` ao montante, o O7.
3. O O7 recebe, acrescenta o O8 aos **destinos**, e como a procura passou de zero para um envia `ACTIVATE` ao
   seu montante, o O2.
4. O O2 faz o mesmo e envia ao O1. O O1, o servidor, marca a rota como ativa com destino O2.

Isto é a **agregação por ramo**: só a transição de 0 para 1 propaga o pedido para cima. É por isso que o
servidor nunca sabe quantos clientes tem, só vê os ramos que lhe pedem o fluxo.

### 3.3 O vídeo (a viagem de volta)

1. A rota do O1 passou a ter destino. A partir da imagem seguinte, o `StreamSource` consegue enviar:
   cada imagem JPEG vai (por omissão; ver secção 15) num pacote RTP (versão 2, tipo 26, número de sequência de 16 bits, *timestamp* de
   90 kHz, SSRC aleatório), com um cabeçalho do overlay à frente: `"OT" | versão 2 | origem | fluxo | salto`.
   O campo **salto** leva o id do nó que envia (o O1, neste primeiro envio).
2. O O1 envia por UDP, para o IP do vizinho, uma cópia para cada destino ativo (aqui, uma só, para o O2).
3. O O2 recebe. Consulta a tabela: **o datagrama veio do montante certo?** (RPF). O campo salto diz O1 e o
   montante do O2 é o O1, por isso aceita. Substitui o salto pelo seu id e envia uma cópia a cada destino
   ativo: o O7, e o O3 se houver clientes por lá.
4. O O7 faz o mesmo com os seus destinos (O8, O6, O5). O O8 recebe, entrega ao `StreamReceiver` local e mostra
   (`--gui`) ou guarda a imagem (`--frame-dir`, usado pelo painel).
5. O recetor mantém: recebidas, perdidas (buracos na sequência), descartadas (chegaram atrasadas) e o
   *jitter* do RFC 3550.

### 3.4 Um segundo cliente no mesmo ramo

O O9 pede o mesmo fluxo. O `ACTIVATE` vai ao O6 e depois ao O7. **O O7 já recebe o fluxo** (porque o O8 o
pediu), por isso só acrescenta o O6 aos seus destinos e **não envia nada para cima**. A partir da imagem
seguinte o O7 envia uma cópia ao O6, e a ligação O2–O7 continua a levar uma só. Foi o que o enunciado pedia
("não queremos que os dados passem duas vezes na ligação O2–O1").

### 3.5 Um cliente sai

O cliente faz Ctrl-C: manda `DEACTIVATE` ao montante antes de fechar. Cada nó retira o vizinho dos destinos e só
propaga o `DEACTIVATE` quando o último destino desaparece. Se era o último cliente do fluxo, o servidor
passa a não ter destinos e pára de enviar (mostra "ninguém a receber"). Se o cliente morre sem avisar, o
efeito é o mesmo: o vizinho dá-o como caído e retira-o dos destinos.

### 3.6 Etapa 3: o `ROUTE_TEST`

O servidor, com `--route-test 5`, envia de 5 em 5 s uma mensagem por fluxo que **segue a mesma árvore do
vídeo**. Cada nó junta o seu id ao `path`, escreve uma linha de log e reenvia aos destinos ativos. O cliente
fica com o caminho completo (`O1>O2>O7>O8`) e é isso que se compara com a tabela de rotas. Não mede atraso,
porque os relógios dos nós não estão sincronizados. Um ramo sem clientes não a recebe.

---

## 4. Como se escolhe e como se troca de caminho

### 4.1 A métrica

O custo de uma ligação é **RTT/2** (média móvel, mínimo 0,1 ms; 1 segundo enquanto ainda não há RTT medido). O custo
de um caminho é a soma. O número de saltos só desempata. Está tudo numa função, `RoutingTable._link_delay`, o
único sítio onde se mexe se se quiser juntar perdas ou jitter.

Porquê latência e não saltos: o enunciado pede "métricas da rede", e dois caminhos com os mesmos saltos
podem ter latências muito diferentes. No cenário 5, o `filme_c` chega ao C5 por 4 saltos rápidos e não por 3 com
uma ligação de 10 ms.

### 4.2 Quando troca e quando não troca

Chega um anúncio novo de um vizinho. O nó atualiza o candidato e volta a escolher:

1. Só entram na escolha os candidatos **viáveis** (4.3) e de época atual (o montante atual vale também com a anterior).
2. Seja D\* o menor atraso. Os candidatos a menos de metade da histerese de D\* contam como **empatados**.
3. Entre os empatados prefere-se o de **menos saltos**, depois o de menor atraso, depois o de menor id.
4. Se já há montante, **só troca** se o melhor for mais de **20 % e mais de 1 ms** melhor (histerese). Senão,
   fica onde está.

Exemplo, com o O5 do cenário 3 antes da correção: o O3 estava a 1,75 ms e o O7 a 1,5 ms. A diferença (0,25 ms)
é abaixo de 1 ms e de 20 %, por isso o O5 ficava no que escolheu primeiro. Foi isso que fazia a árvore depender da
ordem de arranque. Ver a secção 7.

**O que acontece numa troca.** O nó envia um `DEACTIVATE` ao montante antigo e um `ACTIVATE` ao novo, e anuncia o
caminho novo aos vizinhos. Enquanto o novo montante não começa a enviar, o RPF descarta o que chegar do antigo: há
uma falha curta (uma ou duas imagens). Medimos 1 imagem no cenário 2 (atraso de 20 ms no O1→O3).

### 4.3 A condição de viabilidade (para não haver ciclos)

Se só mudássemos a regra de escolha de saltos para latência, formavam-se ciclos: o RTT para o meu montante sobe,
nenhum anúncio chega a avisar, e um vizinho que passa por mim parece agora mais rápido do que o montante. Passo a
usá-lo, e ele passa por mim. A solução é a do Babel (RFC 8966): cada nó guarda o melhor par (atraso, saltos) que
anunciou numa época, e só aceita candidatos de uma época mais recente ou da mesma época com par **estritamente
menor**. Ao longo de um caminho o par só cresce, por isso um vizinho que passe por mim nunca é viável.
O teste que mostrou o ciclo sem esta condição está em `tests/test_routing.py` (rede simulada, várias sementes).

### 4.4 As épocas

O servidor numera as rondas de anúncio (`epoch`) a partir da **hora de arranque em ms**, mais 1 por ronda.
Serve para distinguir anúncios novos de velhos e dá uma propriedade útil: **um servidor reiniciado tem
sempre uma época maior**, por isso é aceite logo, sem esperar pelo tempo de vida das rotas antigas. Depois de uma
retirada (`WITHDRAW`), a rota só aceita épocas **maiores** do que a retirada durante 30 s; isto impede
que anúncios velhos que ainda andam na rede formem um ciclo fantasma (visto no CORE, ensaio 9).

---

## 5. Quando algo falha

### 5.1 Como se deteta

| Situação | Deteção | Tempo |
|---|---|---|
| processo morto, Ctrl-C, `BYE` | o TCP fecha | milissegundos |
| nó congelado (`kill -STOP`) | 6 s sem receber nada | 5 a 7 s |
| ligação cortada por baixo (`ip link down`) | idem (o TCP não fecha) | 5 a 8 s |
| servidor morre | como as anteriores, num vizinho | ms a 6 s |

### 5.2 O que o nó faz quando perde o montante

1. **Reparação rápida.** Escolhe, entre os candidatos viáveis, o de menor latência. Se houver, envia-lhe
   `ACTIVATE` e propaga o novo anúncio. **Sem `WITHDRAW`.** Os nós a jusante nem dão por isso, e o cliente
   perde zero ou uma imagem.
2. **Retirada.** Se não houver candidato viável, o nó apaga os candidatos e os destinos a jusante, deixa os
   subscritores locais pendentes e envia `WITHDRAW` a todos os vizinhos. Quem o recebe do seu montante repete
   o procedimento, e a retirada desce pela árvore. Ao fim de um intervalo de anúncio (até 5 s), o caminho é
   reaprendido (se existir) e os pedidos pendentes voltam a subir.

### 5.3 O que o professor pode pedir, caso a caso

| Pedido | O que acontece | Número para citar |
|---|---|---|
| **Matar um nó intermédio com alternativa** (O7 no cenário 3 com o O5 a receber) | o O5 repara via O3 assim que deteta, sem `WITHDRAW` | 0 ou 1 imagem no O10 e O11 |
| **A mesma queda, do lado do O6** | o O6 fica sem alternativa estável por instantes e o O9, atrás dele, perde imagens; o O8, que só tem o O7, para | O9: 26 a 30 imagens (≈ 1,5 s) |
| **Matar o O3, com o O4 a depender dele** | o O4 só tem o O3 como vizinho: não há para onde ir, retira a rota | até o O3 voltar |
| **Matar um cliente** | o montante retira-o; se era o último do ramo, `DEACTIVATE` sobe e o servidor pára | imediato |
| **Matar o servidor** | o `WITHDRAW` desce até aos clientes em ≈ 3 ms; sem rota fantasma. Ao reiniciar, a época é maior e o vídeo volta | 1 a 2 s |
| **Dois servidores com fluxos distintos** (cenário 5) | `S2` cai: os fluxos do S1 não perdem nenhuma imagem; `filme_d` volta em ≈ 1 s ao reiniciar | 0 imagens nos outros |
| **Mesmo fluxo em dois servidores** (réplica `filme_c`) | o cliente escolhe o de menor latência; se esse cai, passa para o outro | 5 ms no C5, 100 ms no C1, sem perdas |
| **Pôr atraso numa ligação** (`tc netem delay 20ms`) | o RTT sobe pela média móvel; passada a histerese o nó troca **uma só vez** | 1,7 s depois, 1 imagem |
| **Tirar o atraso** | volta ao caminho original, devagar (a média móvel desce) | ≈ 20 s |
| **Cortar uma ligação** (`ip link down`) | só o *timeout* deteta; depois repara | ≈ 6 s sem vídeo |
| **Entra um nó novo** (suplente O7 no cenário 5) | liga-se aos vizinhos do ficheiro; os clientes isolados voltam a ver | 1,2 s + 1,3 s |
| **Arrancar tudo ao mesmo tempo ou um a um** | o overlay completo em ≈ 2 s; a árvore pode diferir em detalhes dentro da histerese | ver secção 7 |

### 5.4 "Os endpoints também redirecionam?"

Todos os nós correm o mesmo código, por isso **qualquer nó com mais do que um vizinho viável pode mudar de
caminho**. O que distingue um cliente de um intermédio é a topologia: nos nossos cenários os clientes são folhas
(um só vizinho), por isso não têm alternativa e, se o montante cai, ficam sem vídeo até ele voltar. É o que se vê
com o O4 no cenário 3.

---

## 6. Dois servidores e vários fluxos

A tabela de rotas é indexada por **(servidor, fluxo)**. Dois servidores com fluxos diferentes são entradas
diferentes, sem interferirem: cada um tem os seus anúncios, as suas épocas e as suas árvores. O cenário 5 é o que
cumpre o requisito (S1 publica `filme_a`, `filme_b` e `filme_c`; S2 publica `filme_c` e `filme_d`) e foi ensaiado no CORE.

O mesmo fluxo em dois servidores (réplica) é um caso à parte. Com `--subscribe filme_c` (sem nome de servidor), o
cliente escolhe o de menor latência acumulada e passa para o outro se esse deixar de ter caminho. Só escolhe depois
de ter as latências medidas, para não decidir com a ligação ainda a custar 1 s (erro que vimos no CORE), e só
troca com ambos vivos se a diferença passar a histerese e se tiverem passado 5 s desde a última troca. Não há
mensagens novas: o cliente usa só a interface pública da tabela.

---

## 7. O problema dos dois caminhos e o que fizemos (D42)

**O que vimos.** Arrancando o cenário 3 de maneiras diferentes, a árvore mudava, e no painel apareciam duas
linhas entre o O7 e a zona do O5/O6.

**Duas causas, independentes.**

1. *Overlay.* Dois caminhos com latência abaixo da histerese são empate, e o nó fica com o que já tinha. O O5
   podia ser servido pelo O3 ou pelo O7. É o desenho: trocar por 0,25 ms custa uma falha de vídeo e não compensa.
2. *Underlay.* O O5 e o O6 tinham os IPs 10.0.0.1 e 10.0.0.2, na sub-rede da ligação r9–r10. O OSPF anuncia essa
   sub-rede a partir dos dois routers, e do O7 havia três caminhos com o mesmo custo (r5–r7–r9, r5–r7–r10,
   r5–r8–r10). O kernel reparte por eles (ECMP). Por isso o caminho IP de uma ligação overlay dependia do par de IPs
   e o painel desenhava dois.

**O que o professor sugeriu** (um custo grande num dos caminhos) e que **aplicámos** no cenário 3:

- custo OSPF 20 nas ligações r6–r7, r7–r10 e r8–r10 (as outras ficam a 10), registado em
  `topologies/cenario3.custos.json` e escrito no `frr.conf` de cada router;
- o O5 passa a usar o IP da interface do r9 para o r7 (10.0.2.1) e o O6 o do r10 para o r8 (10.0.3.1), em
  sub-redes diferentes;
- 10 ms de atraso de base na ligação r6–r9, que só a ligação overlay O3–O5 usa: o O5 passa a ter um caminho
  claramente melhor (O7) e o outro (O3) fica como alternativa para as falhas.

**Como se prova.** `python3 topologies/caminhos_ip.py cenario3` lê o XML, calcula os caminhos IP de menor custo entre
os vizinhos do overlay e assinala os empates. Antes da alteração: 3 sentidos com empate (O5→O7, O7→O5, O7→O6).
Depois: nenhum. O teste `IpPathsTest` garante que o cenário 3 e o 5 não voltam a ter empates, que os custos do XML são os do
ficheiro `.custos.json` e que a O3–O5 é a única ligação overlay com atraso de base (e que o caminho dela é
r3>r6>r9, o que o enunciado descreve como n9 → n5 → n2).

**No CORE** (2026-12-07), com esta topologia, a árvore do arranque e o `ROUTE_TEST` foram confirmados. Os ensaios 6 e 8
foram repetidos (2026-12-13): como o O5 passou do O3 para o O7, o ensaio 6 mata o O7 e o O5 repara via O3; no ensaio 8
(`netem` no r9 `eth1`) o O5 troca uma só vez para o O6, sem perdas, e volta ao O7 ≈ 17 s depois. Não aplicar `tc` à
ligação r6–r9, que já leva os 10 ms.

**O que dizer se perguntarem se a árvore é determinística.** Nos cenários 3 e 5 desenhámos os custos para que
a escolha seja clara e não dependa da ordem. Em geral, não: com caminhos quase iguais fica o que chegou primeiro, e
isso é consequência de querermos estabilidade (a alternativa, sem histerese, oscilaria a cada variação do RTT).

---

## 8. O servidor e o cliente por dentro

### Servidor (`ott --serve topo.json -i S1 --publish-flow filme_a[=ficheiro] ...`)
- Lê o ficheiro de topologia, abre TCP e UDP. Responde a `REGISTER` e `REPLACE`.
- Uma thread (`AnnouncementPublisher`) envia a cada `--announce-interval` (5 s) um `ANNOUNCE` por fluxo.
- Uma thread por fluxo (`StreamSource`) lê o ficheiro MJPEG em ciclo, empacota em RTP e chama `forwarder.send`.
  Se não houver destinos ativos, não envia.
- Com `--route-test S` envia o `ROUTE_TEST` a cada S segundos.
- Opcionais: `--fragment [N]` e `--fec` partem cada imagem em vários pacotes, com paridade (secção 15).

### Cliente (`ott -i C1 -b IP --subscribe S1:filme_a --gui`)
- Regista-se, liga-se aos vizinhos, recebe os anúncios.
- O `SubscriptionManager` pede o fluxo (`ACTIVATE`) quando a rota aparece, e mantém o pedido pendente se o caminho se
  perder. Em Ctrl-C envia `DEACTIVATE` antes de sair.
- O `StreamReceiver` vê os pacotes, deteta perdas pelo número de sequência, calcula o jitter, e entrega a imagem a quem
  a mostra (Tkinter com `--gui`, ficheiro com `--frame-dir`).
- Com `--live` mostra um quadro com recebidos, ritmo, perdidos, vizinho de onde vem e latência.
- Opcionais: `--playout adaptive|MS` (buffer de playout) e `--receiver-report S` (relatórios até ao servidor), secção 15.

### Concorrência (para a pergunta "e se duas mensagens chegarem ao mesmo tempo?")
Há uma thread por vizinho, e os handlers correm nelas. A tabela de rotas tem um lock; **as mensagens que ela decide
enviar entram numa fila única e saem por ordem fora do lock**. Antes disso, duas threads podiam trocar a ordem de
um `ACTIVATE` e de um `DEACTIVATE` e deixar um ramo órfão (defeito visto no CORE, D28). Uma exceção num handler é
registada e não fecha a ligação (D29).

---

## 9. As decisões e as alternativas que descartámos

| Decisão | Porquê | Alternativa que não usámos |
|---|---|---|
| Python, só biblioteca standard | código do livro em Python; nada a instalar nos nós | – |
| TCP no controlo, UDP no vídeo | fiabilidade e deteção de quedas / tempo real | tudo em UDP |
| Prefixo de 4 bytes em vez de linha JSON | delimita sem depender do conteúdo, recusa mensagens enormes | uma linha por mensagem (sugestão do guião) |
| Estratégia 1 de rotas (servidor anuncia, cliente ativa) | cobre o exemplo do enunciado (rota inativa/ativa, replicação) | pedidos dos clientes por inundação |
| Latência como métrica | pedido do enunciado; os saltos não são "rede" | saltos |
| Histerese de 20 % e 1 ms | evitar oscilações; cada troca custa imagens | trocar sempre para o melhor |
| Condição de viabilidade (Babel) | sem ela formam-se ciclos com métrica de latência | só épocas |
| Épocas a partir da hora | servidor reiniciado aceite logo | contador reiniciado |
| RPF estrito | sem duplicados nem ciclos de dados | aceitar de qualquer vizinho |
| Vizinho de entrada por id e não por IP | o IP de origem falhou no CORE (routers com várias interfaces) | IP da ligação TCP |
| Subscrições agregadas | escala e corresponde à tabela do enunciado | um pedido por cliente até ao servidor |
| `TCP_NODELAY` | o Nagle inflacionava o RTT | – |
| Sem TTL no `ANNOUNCE` | a inundação acaba sozinha (só reenvia quando aprende algo novo) | TTL por mensagem |
| Escolha de servidor no cliente (réplicas) | sem mensagens novas | anycast nas rotas |
| Custos OSPF e atraso de base (D42) | cada ligação overlay com um só caminho IP | deixar o ECMP |
| Paridade XOR opcional (D44) | repõe um fragmento sem esperar por retransmissão | retransmissão; RFC 2435/5109 completos |
| Playout adaptativo opcional (D45) | ritmo regular com o menor atraso que a rede permita | atraso fixo (também disponível) |
| Relatórios do recetor por TCP, salto a salto (D46) | o servidor passa a saber como o vídeo chega | RTCP por UDP direto ao servidor |

---

## 10. Resultados para citar

**Overlay** (10 repetições): processo morto detetado em ≈ 0,02 s; reentrada em ≈ 1,9 s; nó congelado em 5 a 7 s;
substituto em ≈ 7,2 s; arranque simultâneo do cenário 2 (versão anterior, 5 nós) em ≈ 2,5 s. RTT no CORE 1 a 2 ms (o `ping` dá 0,1 ms; o resto
é Python); com 20 ms de atraso por lado, 41,1 a 41,6 ms.

**Rotas:** reparação com alternativa no mesmo milissegundo, 0 ou 1 imagem perdida; servidor que cai, `WITHDRAW` aos
5 clientes em 3 ms; link cortado, 6 s sem vídeo (o do *timeout*); troca por atraso, 1,7 s depois e 1 imagem.

**Poupança de tráfego** (cenário 3, `filme_a`, 4 clientes): 9 ligações overlay contra 14 sem overlay.

**Streaming** (localhost, `tests/medicoes_streaming.py`, cadeia de 3 saltos, 500 imagens): 0 perdas, cerca de
0,7 ms por salto, jitter abaixo de 0,25 ms. Cada imagem (8,3 KiB em média) são seis fragmentos IP, por isso com
10 % de perdas de pacotes perdem-se ≈ 48 % das imagens (previsto; medido no CORE: 49,4 %).

**Extras** (CORE, cenário 2, 5 repetições; secção 15): imagens perdidas a 1/5/10 % de perdas: base 6,0/27,0/49,4 %, com
FEC 0,2/5,4/18,2 %. Com 50 ± 30 ms de atraso: sem playout 2,6 % (e 20 ms de jitter no ecrã), adaptativo 0,65 % (0,24 ms no
ecrã, margem 59 ms), fixo 60 ms 1,4 %.

**Testes:** 395 testes automáticos (`PYTHONPATH=src python3 -m unittest discover -s tests -t .`), com nós reais em
localhost.

---

## 11. Demonstração

Antes (na véspera): os testes, e abrir no CORE o cenário escolhido, fazer *Start* e esperar ≈ 30 s pelo OSPF.
Confirmar com `ping` de um cliente ao servidor.

**Roteiro (cenário 5, o que cumpre os requisitos; 10 minutos).** `sudo make dashboard CEN=cenario5`, abrir
`http://127.0.0.1:8080`, **Lançar tudo**.

1. *Overlay e rotas.* Separador **Rotas**, "todos os nós": uma linha por fluxo com custo, origem, destinos e estado.
   Dizer: "os fluxos que ninguém pede estão inativos".
2. *O pedido.* Separador **Vídeo**: os cinco clientes a ver os seus filmes. Clicar numa janela: o caminho acende a amarelo
   no grafo. Mostrar a **poupança de tráfego** (separador Caminhos).
3. *Etapa 3.* Separador **Caminhos**: o `ROUTE_TEST` de cada subscrição, `S1>O1>O5>C1`.
4. *Cai um intermédio.* Clicar num nó do caminho, **Matar**. O vídeo continua (reparação) ou pára (sem alternativa); explicar qual.
   **Lançar** para o voltar.
5. *Cai um servidor.* Matar o S2: os fluxos do S1 continuam, o `filme_d` pára. Matar o S1: o `filme_c` dos clientes
   com subscrição sem servidor passa para o S2 sem perdas.
6. *Atraso.* Clicar numa ligação do caminho, **+50 ms**: ver o RTT subir e o caminho trocar uma só vez.
7. *Separador Clientes:* mudar o filme de um cliente e ver o ramo novo subir.

**Se o painel falhar**, à mão (um terminal por nó, comandos em `docs/CENARIO5.md`):
`./bin/ott --serve topologies/cenario5.json -i S1 --publish-flow filme_a --live`, e nos outros
`./bin/ott -i O1 -b <IP do S1> --live`. Para matar: `Ctrl-C` no nó; para atrasar: `tc qdisc add dev eth0 root netem delay 50ms` no router.

---

## 12. Perguntas prováveis

**Porque TCP no controlo e UDP no vídeo?** TCP dá fiabilidade e a queda da ligação revela logo que um vizinho saiu;
no vídeo não vale a pena retransmitir uma imagem que já passou.

**Como evitam ciclos?** Em três sítios: a condição de viabilidade do Babel nas rotas, o RPF estrito nos dados, e
nunca devolver um anúncio ao emissor nem ao montante.

**E se o `WITHDRAW` se perder?** O tempo de vida das rotas: um candidato sem anúncios há 30 s é esquecido e o
nó repara ou retira.

**Porquê histerese?** Sem ela o montante oscilava a cada variação do RTT e cada troca custa imagens. Com ela, troca
só quando compensa.

**A árvore é sempre a mesma?** Não necessariamente, com caminhos quase iguais fica o que chegou primeiro. Nos nossos
cenários desenhámos os custos para a escolha ser clara (secção 7).

**Como sabem que o nó morreu?** Fecho do TCP ou `BYE` em milissegundos; sem isso, 6 s sem receber nada.

**Porque é que não deteta mais depressa a ligação cortada?** Porque o TCP não fecha; o *timeout* de 6 s é um
compromisso (mais baixo dá falsos positivos). Podia baixar-se com mais sondas.

**Como escala com os clientes?** Os pedidos agregam-se por ramo, por isso o servidor envia uma cópia por ramo e o custo
de um cliente novo é uma mensagem até ao primeiro nó que já recebe o fluxo.

**O servidor sabe quantos clientes tem?** Não, só vê os ramos. É um efeito da agregação.

**Porque o id no datagrama e não o IP?** O IP de origem não é o da ligação TCP quando um router tem várias
interfaces; falhou no CORE (D26).

**Que perdas aguenta o vídeo?** Por omissão, pouco: cada imagem tem em média seis fragmentos IP e perder um perde a
imagem. Com 1 % de perdas, 6 % das imagens. Como extra, `--fragment` e `--fec` partem a imagem em pacotes RTP e juntam um
pacote de paridade, que repõe **um** fragmento perdido por imagem; duas perdas na mesma imagem, ou uma rajada, continuam a
perdê-la. Medido no CORE com 10 % de perdas independentes: de 49,4 % para 18,2 % (teoria 17,3 %; secção 15).

**E se o relógio do servidor recuar?** A época é a hora; o servidor só seria aceite ao fim de 30 s. É um risco aceite.

**O que acontece se o bootstrapper cair?** Os nós já ligados continuam; um nó novo insiste a registar-se (testado:
liga 3 s depois de o servidor voltar).

**Podem correr um nó a meio?** Sim, é o suplente O7 do cenário 5: entra, liga-se aos vizinhos do ficheiro e os
clientes isolados voltam a ver vídeo.

**Qual é a diferença para o OSPF?** O OSPF encaminha pacotes IP entre routers; o nosso overlay escolhe, por fluxo,
uma árvore de distribuição entre aplicações e replica o vídeo. Usamos o OSPF por baixo (no CORE).

**O que é `ottctl`?** Uma ferramenta nossa para lançar cenários, provocar falhas e correr testes, e o painel web.
Não faz parte do enunciado.

**O que ficou por fazer?** Proteção contra rajadas (a paridade só repõe um fragmento por imagem), perdas e jitter na
métrica de encaminhamento (os relatórios do recetor chegam ao servidor mas não mexem nas rotas), deteção mais rápida de
ligações cortadas, nós novos sem os pôr no ficheiro, autenticação.

**O servidor sabe como o vídeo chega aos clientes?** Só com `--receiver-report S` nos clientes: recebe, por fluxo e cliente,
perdas, jitter e imagens perdidas e recuperadas (secção 15).

---

## 13. Lista de verificação antes da defesa

- [ ] `PYTHONPATH=src python3 -m unittest discover -s tests -t .` passa.
- [ ] CORE com o cenário escolhido em *Start*, 30 s de espera, `ping` do cliente ao servidor.
- [x] `ROUTE_TEST` ensaiado no CORE (`--route-test 5` num servidor): cada cliente regista `S1>...>Cn`.
- [x] Cenário 3 com a topologia nova: árvore confirmada no CORE.
- [x] Ensaios 6 e 8 invertidos repetidos.
- [x] Extras: medições no CORE concluídas (`tools/medir_extras.py`).
- [x] Relatório compilado (`make -C docs/relatorio`), 12 páginas ou menos.
- [ ] `make entrega` gera `entrega/ESR-TP2-PLx-Gy-Codigo.zip` (editar PL e G no `Makefile` ou passar `TURNO=PL3 GRUPO=G3`).

---

## 14. Comparação com o PIM

O PIM é multicast ao nível IP, feito pelos routers; o nosso é multicast **aplicacional**: a árvore liga programas `ott` e
cada réplica é um datagrama UDP unicast para um vizinho (`forwarding.py`, `_forward`). As ideias são em boa parte as
mesmas. Em uma frase: o nosso desenho parece-se com o **PIM-SSM** (opt-in, uma árvore por fonte, sem RP), mas descobre o
caminho para a fonte sozinho em vez de o pedir ao encaminhamento unicast.

### Semelhanças

| PIM | No nosso overlay | Onde no código |
|---|---|---|
| **Opt-in** (PIM-SM) | o vídeo só segue para quem o pediu; sem destinos, o servidor não emite | `_forward`, `active_destinations` |
| **Join / Prune** | `ACTIVATE` / `DEACTIVATE`, salto a salto em direção à fonte; só a passagem da procura de 0 para 1 e de 1 para 0 sobe | `handle_activate`, `handle_deactivate` |
| Estado **(S,G)**, árvore por fonte | rotas e destinos por `(servidor, fluxo)`; a árvore tem raiz no servidor | `RouteEntry`, `RoutingTable.routes` |
| **SSM** | `--subscribe S1:filme_a` diz a fonte e o conteúdo | `subscriptions.py` |
| **RPF** | os dados só são aceites do montante; o `ACTIVATE` vai para o montante e um vindo dele é recusado | `_receive_loop` (`incoming != upstream`), `handle_activate` |
| **Soft state** (só em parte, ver abaixo) | o que se aprende da fonte expira sem anúncios (`route_ttl`, 30 s) | `RoutingTable.expire` |

**Cuidado com o soft state.** No PIM-SM o próprio *join* é retransmitido periodicamente e o estado expira. No nosso, só as
**rotas** (os candidatos aprendidos dos `ANNOUNCE`) são *soft state*. Os **destinos** criados pelo `ACTIVATE` não têm
temporizador nem são refrescados: saem com um `DEACTIVATE`, com a queda da ligação ao vizinho (fecho do TCP ou 6 s sem
nada) ou quando o nó fica sem caminho. Funciona porque o controlo vai em TCP, que entrega ou denuncia a queda; o preço é
não haver reenvio que corrija um pedido ignorado (só volta a ser enviado quando o montante muda).

**Subscrição sem servidor (D38).** `--subscribe filme_c` parece ASM, mas não é: o cliente escolhe **um** servidor e junta-se
a esse `(servidor, fluxo)`; nunca recebe de dois. É seleção de réplica no cliente.

### Diferenças

| Aspeto | PIM | Nosso |
|---|---|---|
| Ponto de encontro | PIM-SM usa um **RP** e árvores partilhadas (\*,G), com encapsulamento até ao RP | não há RP nem árvore partilhada; os clientes conhecem a fonte pelos anúncios |
| Caminho para a fonte | **independente do protocolo**: consulta a MRIB | o `ANNOUNCE` é o nosso próprio encaminhamento (vetor de distâncias, mais parecido nisto com o DVMRP) |
| Verificação RPF | pela **interface** de entrada | pelo **id do nó** do salto anterior, no datagrama (o IP de origem falha com várias interfaces, D26); sem autenticação |
| Métrica | a do encaminhamento unicast | latência acumulada (RTT/2 por ligação), saltos a desempatar, histerese |
| Ciclos | confia no encaminhamento unicast | condição de viabilidade do Babel (D34), além do RPF |
| Fontes | não anuncia periodicamente os caminhos | a fonte envia `ANNOUNCE` de 5 em 5 s por toda a rede (inundação de **controlo**, não de dados como no PIM-DM) |
| Camada | routers, endereços de grupo, IGMP/MLD | aplicações; sem endereços de grupo nem IGMP (o cliente é ele próprio um nó) |
| Custo na rede física | uma cópia por ligação da árvore IP | a mesma ligação física pode levar o vídeo várias vezes (ligações overlay que partilham troços) |

**Se perguntarem «porque não usaram multicast IP/PIM?»** O enunciado pede um overlay aplicacional. O overlay também não
exige suporte multicast nos routers e deixa-nos escolher a métrica; em troca, há mais atraso por salto e cópias repetidas
em ligações físicas partilhadas.

---

## 15. Extras de streaming: paridade XOR, playout adaptativo e relatórios

> Implementados na branch `extras-streaming` (D44 a D46), ainda fora do `main`, cobertos por testes automáticos e
> medidos no CORE (cenário 2; ver «Resultados medidos» no fim da secção e `ESTADO.md` secção 7). São opcionais: sem as opções, o
> sistema é o descrito acima. Ligam-se no `ott` ou com `ottctl up CEN --stream fragment,fec,playout=adaptive,rr=5`.

### Paridade XOR (`--fragment`, `--fec`)

Cada imagem é partida em `n` pedaços de até 1400 bytes, um por pacote, e junta-se um pacote de paridade
`P = F0 xor F1 xor ... xor Fn-1` (o último pedaço preenchido com zeros). Como `x xor x = 0`, se faltar o `Fk`, o XOR de
`P` com todos os outros dá `Fk`. O tamanho do JPEG vai no cabeçalho, para cortar os zeros.

- **Recupera uma perda por imagem**, sem pedir nada ao servidor (não há retransmissão nem RTT a mais). Duas perdas na
  mesma imagem, ou perdas em rajada, não se recuperam.
- **Custo:** um pacote a mais por imagem (com `n = 7`, cerca de 15 %).
- **Fragmentar sozinho não ajuda.** Com 10 % de perdas independentes e 7 pedaços, perde-se `1 - 0,9^7`, cerca de 52 % das
  imagens (hoje, com 6 fragmentos IP, cerca de 48 %). Com a paridade, a imagem só se perde com 2 ou mais perdas em 8
  pacotes: `1 - (0,9^8 + 8·0,1·0,9^7)`, cerca de 19 % (17,3 % com os tamanhos reais; medido: 18,2 %).
- Só o servidor e o cliente sabem disto; os nós intermédios reenviam os pacotes como sempre.

### Playout adaptativo (`--playout adaptive`)

Os pacotes saem a ritmo certo e chegam a ritmo irregular (jitter). O cliente guarda cada imagem até ao instante
`t + d + max(K·v, 10 ms)` e só então a mostra:

- `t` é o timestamp RTP (quando foi gerada) e `r` o instante em que a imagem fica completa (uma observação por imagem);
- `d`, atraso estimado: `d = (1-a)·d + a·(r - t)`;
- `v`, variação estimada: `v = (1-b)·v + b·|r - t - d|` (`a = b = 0,1`);
- `K·v` (K = 4) é a margem: **K maior** dá menos imagens atrasadas e mais atraso. Os 10 ms mínimos (nossos) cobrem o
  escalonamento das threads quando quase não há jitter. O atraso acrescentado não passa de 2 s.

Os relógios não estão sincronizados e não faz mal: a diferença entre eles está dentro de `r - t`, logo dentro de `d`, e
cancela-se. O valor só é recalculado no início de um «surto» e fica fixo durante ele, para o ritmo não oscilar. Na voz há
silêncios que separam os surtos; no vídeo não, por isso (adaptação nossa) recalculamos no arranque, com uma fonte nova
(SSRC), depois de uma pausa de 1 s ou mais, após 3 imagens tardias seguidas e periodicamente (1 s depois do arranque, depois
a cada 5 s), para o atraso também poder descer. Cada recálculo dá um pequeno salto no ritmo. Uma imagem que chega depois do
seu instante conta como tardia e não é mostrada. `--playout 60` usa antes um atraso fixo de 60 ms, para comparar.

### Relatórios do recetor (`--receiver-report S`)

De `S` em `S` segundos o cliente envia, por fluxo, um `RECEIVER_REPORT` (inspirado no RTCP) ao montante; cada nó só o aceita
de um destino ativo e reenvia-o até ao servidor, que guarda o último por cliente e o mostra no `status` e no painel. Leva
perdas, jitter, número de sequência e imagens perdidas e recuperadas, contados por emissão (recomeçam se o servidor
reiniciar). Está desligado por omissão porque um nó da versão anterior fecha a ligação ao receber o tipo novo.

### Resultados medidos (CORE, cenário 2, `netem` só para o C1)

| Perdas | base | só fragmentado | com FEC |
|---|---|---|---|
| 1 % | 6,0 % | 7,2 % | 0,2 % |
| 5 % | 27,0 % | 29,4 % | 5,4 % |
| 10 % | 49,4 % | 49,7 % | 18,2 % |

Custo: 7,7 datagramas por imagem contra 6,7 sem paridade. Playout adaptativo: com 20 ± 15 ms, jitter no ecrã de 10,9 para
0,16 ms, margem 28 ms, 0,68 % perdidas (o fixo de 60 ms não perde nada, mas gasta o dobro); com 50 ± 30 ms, de 20 para
0,24 ms, margem 59 ms, 0,65 % perdidas (fixo: 1,4 %). Tudo junto (5 % e 20 ± 15 ms): 6,2 % perdidas. Relatórios: o servidor viu 9,96 % de perdas no C1 (10 % aplicados) e 0 no C2.

- **Quando é que o fixo é pior que o adaptativo?** Com muito jitter (1,4 % contra 0,65 %), porque não sobe a margem; e
  depende do atraso da imagem em que ancorou. Se o atraso subir de vez, reancora ao fim de 3 tardias seguidas. Com a rede
  calma o fixo de 60 ms perde menos (0 %), à custa do dobro da margem.
- **O playout tira o jitter?** Não o da rede, só o da apresentação, à custa de atraso e de algumas imagens tardias.

### Se perguntarem pelos limites

A paridade repõe só um fragmento por imagem; o contador de imagens incompletas só avança quando chega outro fragmento; os
nós intermédios contam perdas por pacote e sobrestimam com reordenação.

### Um defeito que as medições apanharam (D47)

No teste N4 o cliente perdia 71 % das imagens, muito acima dos ≈ 47 % esperados. A causa era a ferramenta de testes: o
`netem` ficava na ligação de acesso do O3, que o vídeo atravessa duas vezes (≈ 1 − 0,9¹² ≈ 72 %). Corrigido no `ottctl`
(`hop_link`), o N4 mede 43,9 a 48,4 % (3×).
