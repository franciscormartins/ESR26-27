# Protocolo de controlo do overlay – especificação

Implementação de referência: `src/ott/protocol.py` (formato e validação) e `src/ott/node.py` (comportamento).
Esta especificação cobre as mensagens do elemento 1 (overlay), o controlo de rotas e o
encaminhamento de dados da Etapa 2, e ainda os extras opcionais de streaming (fragmentação com paridade, §3.6, e
relatórios do recetor, §3.9). `ANNOUNCE`, `ACTIVATE`, `DEACTIVATE` e `WITHDRAW` são tratados por
`src/ott/routing.py`; o RTP/JPEG segue por UDP através de `src/ott/forwarding.py`.

## 1. Transporte e formato

- Controlo sobre **TCP**, porta por defeito **5000**. Uma só ligação por par de nós, full-duplex.
- Cada mensagem é um objeto JSON em UTF-8 **precedido por 4 bytes (big-endian) com o tamanho do JSON**.
  Tamanho máximo: 1 MiB.
- Envelope (igual para todas as mensagens):

```json
{"type": "<TIPO>", "src": "<id do nó emissor>", "data": { ... }}
```

- `type` tem de ser um dos tipos abaixo; `src` é uma string não vazia; `data` é sempre um objeto
  (vazio se o tipo não tiver campos).
- Uma mensagem que não cumpra o formato é **rejeitada**: ao enviar levanta `ProtocolError`;
  ao receber numa ligação entre vizinhos fecha essa ligação (e regista um aviso);
  ao receber no serviço de bootstrap fecha a ligação sem resposta.

Nota (decisão): o guião sugeria uma linha JSON terminada em `\n`. Usámos prefixo de tamanho porque
não depende de o JSON conter ou não quebras de linha e permite rejeitar mensagens gigantes antes de as ler.

## 2. Mensagens

| Tipo | Sentido | Campos em `data` (obrigatórios) | Quando |
|---|---|---|---|
| `HELLO` | nó ↔ nó | – | 1.ª mensagem de cada ligação (o que liga envia, o que aceita responde) |
| `PING` | nó → vizinho | `ts` (número) | de `keepalive` em `keepalive` segundos, a todos os vizinhos |
| `PONG` | vizinho → nó | `ts` (número, **o mesmo do PING**) | em resposta imediata a cada PING |
| `BYE` | nó → vizinho | `reason` (opcional; `"duplicate"` ao fechar uma ligação duplicada) | saída limpa; o vizinho fecha a ligação sem esperar timeout |
| `REGISTER` | nó → bootstrapper | – | ao entrar no overlay (`ott -b`) |
| `REPLACE` | nó → bootstrapper | `have` (lista de ids), `lost` (lista de ids), `need` (inteiro > 0) | nó com menos de X vizinhos há mais de `replace_interval` s |
| `NEIGHBORS` | bootstrapper → nó | `neighbors`: lista de `{id, host, port}` | resposta a `REGISTER` ou `REPLACE` (pode ser lista vazia) |
| `ERROR` | bootstrapper → nó | `reason` (string) | nó desconhecido do ficheiro de topologia |
| `ANNOUNCE` | servidor → overlay | `server_id`, `flow`, `epoch`, `metric` (`delay` opcional) | anúncio periódico de um fluxo; reencaminhado pelos nós |
| `WITHDRAW` | nó → vizinhos | `server_id`, `flow`, `epoch` | o nó perdeu o caminho para o fluxo e não tem alternativa viável |
| `ACTIVATE`, `DEACTIVATE` | nó → vizinho de montante | `server_id`, `flow` (`subscriber_id` opcional, informativo) | abrir/fechar o ramo deste nó para um fluxo (subscrições agregadas) |
| `ROUTE_TEST` | servidor → árvore do fluxo | `server_id`, `flow`, `seq` (inteiro > 0), `path` (lista de 1 a 64 ids; o servidor é o primeiro) | teste de caminhos (Etapa 3): gerado pelo servidor (`--route-test S`) e reenviado pelos ramos ativos; ver §3.8 |
| `RECEIVER_REPORT` (**opcional**, D46) | cliente → montante → … → servidor | `server_id`, `flow`, `client`, `ssrc`, `fraction_lost`, `lost`, `highest_seq`, `jitter`, `hops` (`frames`, `frames_lost`, `recovered` opcionais) | relatório periódico do recetor (`--receiver-report S`, desligado por omissão); ver §3.9 |

`PING`/`PONG` cumprem o papel do "HELLO/KEEPALIVE (nó, timestamp)" do guião. O `ts` é o relógio
**monotónico do emissor do PING**; só ele o interpreta (o outro lado limita-se a devolvê-lo),
por isso não é preciso sincronizar relógios.

Exemplos:

```json
{"type":"HELLO","src":"O2","data":{}}
{"type":"PING","src":"O2","data":{"ts":12345.678}}
{"type":"PONG","src":"S1","data":{"ts":12345.678}}
{"type":"REGISTER","src":"O2","data":{}}
{"type":"NEIGHBORS","src":"S1","data":{"neighbors":[{"id":"C1","host":"10.0.1.21","port":5000}]}}
{"type":"REPLACE","src":"C1","data":{"have":[],"lost":["O2"],"need":1}}
{"type":"ERROR","src":"S1","data":{"reason":"nó desconhecido"}}
{"type":"ANNOUNCE","src":"S1","data":{"server_id":"S1","flow":"filme_a","epoch":1,"metric":0,"delay":0.0}}
{"type":"ANNOUNCE","src":"O2","data":{"server_id":"S1","flow":"filme_a","epoch":1,"metric":1,"delay":0.0007}}
{"type":"WITHDRAW","src":"O2","data":{"server_id":"S1","flow":"filme_a","epoch":7}}
{"type":"ACTIVATE","src":"C1","data":{"server_id":"S1","flow":"filme_a","subscriber_id":"C1"}}
{"type":"ACTIVATE","src":"O2","data":{"server_id":"S1","flow":"filme_a","subscriber_id":"C1"}}
{"type":"ACTIVATE","src":"O5","data":{"server_id":"S1","flow":"filme_a"}}
{"type":"DEACTIVATE","src":"C1","data":{"server_id":"S1","flow":"filme_a","subscriber_id":"C1"}}
{"type":"ROUTE_TEST","src":"S1","data":{"server_id":"S1","flow":"filme_a","seq":4,"path":["S1"]}}
{"type":"ROUTE_TEST","src":"O2","data":{"server_id":"S1","flow":"filme_a","seq":4,"path":["S1","O2"]}}
```

Nos exemplos de rota, `src` muda quando a mensagem é reenviada por um nó intermédio;
`server_id` e `flow` mantêm a identidade original. `subscriber_id`, quando existe, indica
apenas quem abriu ou fechou o ramo (útil nos logs); a subscrição é identificada pelo par
(vizinho emissor, rota).

## 3. Interações

### 3.1 Entrada no overlay (estratégia 2, `ott -b`)

```
nó                      bootstrapper (servidor)
 |--- REGISTER ------------->|   lê o ficheiro de topologia
 |<-- NEIGHBORS [v1,v2,...] -|   (ou ERROR se o id não existe)
 |
 |--- HELLO ---------------> v1      (TCP novo para cada vizinho)
 |<-- HELLO ---------------- v1
 |   ... PING/PONG periódicos ...
```

A ligação ao bootstrapper é de curta duração (um pedido, uma resposta). O ficheiro de topologia é
escrito à mão (`topologies/*.json`); as ligações são bidirecionais e o nó volta a tentar ligar-se
aos vizinhos em baixo de `retry_interval` em `retry_interval` segundos.

Estratégia 1 (`ott viz1 viz2`): igual, sem REGISTER; os vizinhos são os endereços dados na linha de comandos.

### 3.2 Ligação duplicada

Se dois nós se ligarem um ao outro ao mesmo tempo existem duas ligações TCP. Ambos aplicam a mesma
regra: **mantém-se a ligação iniciada pelo nó de menor id** e a outra é fechada. O módulo de rotas
só vê um evento `up` por vizinho.

Como cada lado só vê as ligações à medida que chegam, um nó pode já ter adotado (e dado como `up`) a
ligação que o outro lado vai fechar. Por isso quem fecha uma duplicada envia antes `BYE` com
`reason: "duplicate"`. Quem o recebe numa ligação que tinha como ativa retira-a **sem disparar `down`** e
espera até `DUPLICATE_GRACE` (3 s) pela ligação vencedora, que então é adotada **sem novo `up`**. Se a
vencedora não chegar a tempo, dispara-se o `down`. Um `BYE` sem `reason` é uma saída normal (`down` imediato).

### 3.3 Vivacidade e RTT

- Cada nó envia `PING` a todos os vizinhos de 2 s em 2 s (`keepalive`).
- Qualquer mensagem recebida atualiza o "visto pela última vez". Se passarem mais de 6 s (`dead_after`)
  sem nada, o vizinho é dado como morto e a ligação fechada.
- O fecho da ligação TCP (processo morto, `BYE`) é detetado imediatamente, sem esperar pelo timeout.
- RTT = `monotonic() - ts` quando chega o `PONG`. Guarda-se uma **média móvel** (`0.3·amostra + 0.7·anterior`);
  amostras fora de [0, 60] s são descartadas.

### 3.4 Substituição de vizinhos

Opção `--min-neighbors X` (por omissão 0 = desligada):

```
nó fica com < X vizinhos durante replace_interval (5 s)
 |--- REPLACE {have, lost, need} --->|
 |<-- NEIGHBORS [candidatos] --------|
 |--- HELLO ---> candidato ...         (tem substitute_wait = 10 s para ligar)
```

O bootstrapper escolhe candidatos entre os nós que já se registaram (mais o seu próprio nó), excluindo
o pedinte, os vizinhos atuais (`have`) e os perdidos (`lost`); prefere os que já são vizinhos de algum
dos vizinhos atuais. Um candidato que não ligue a tempo é esquecido e passa a `lost`, de modo a
propor-se outro na tentativa seguinte. Se não houver candidatos, `lost` é limpo e o ciclo recomeça.

### 3.5 Ativação e desativação de um fluxo (Etapa 2)

O servidor é o único que origina rondas `ANNOUNCE`. Os nós intermédios retransmitem essas
mensagens e podem retransmitir uma nova cópia quando encontram um caminho melhor; não criam
épocas de anúncio próprias. A escolha do caminho e a reação a falhas estão em §3.7.

Quando o cliente quer receber um fluxo, chama `RoutingTable.activate(node, server_id, flow)`.
As subscrições são **agregadas por ramo**: cada nó guarda os vizinhos a jusante que pediram o
fluxo (`destinations`) e os subscritores locais, e só envia `ACTIVATE` ao seu `upstream`
quando a procura passa de zero para um. Os pedidos seguintes que chegam a um nó já ativo
ficam nesse nó. O servidor não reencaminha o pedido.

```
C1 (nó A) --ACTIVATE--> X --ACTIVATE--> Y --ACTIVATE--> S
C2 (nó B) --ACTIVATE--> X          (X já tem procura: não envia nada)
C1 sai    --DEACTIVATE-> X         (ainda há B: não envia nada)
C2 sai    --DEACTIVATE-> X --DEACTIVATE--> Y --DEACTIVATE--> S   (procura chegou a zero)
```

Ao terminar, o cliente chama `RoutingTable.deactivate(...)`. Cada nó retira o vizinho dos
destinos e só envia `DEACTIVATE` ao montante quando a procura volta a zero. Pedidos repetidos
são idempotentes; um `ACTIVATE` vindo do próprio montante é rejeitado. Quando um anúncio muda
o montante de uma rota com procura, o nó envia um só `DEACTIVATE` ao antigo e um só
`ACTIVATE` ao novo. Se cair o montante, a procura fica pendente e a rota passa a inativa;
quando é aprendida uma alternativa, o ramo é aberto pelo novo montante. Se o envio de um
pedido falhar, a queda da ligação tem o mesmo efeito. Ainda não existe confirmação de
subscrição.

### 3.6 Encaminhamento dos dados (Etapa 2)

O controlo continua em TCP. Os pacotes identificados por `(server_id, flow)` são enviados
por UDP na porta 6000. `OverlayForwarder` obtém os destinos com
`RoutingTable.active_destinations(...)`, encaminha uma cópia por vizinho a jusante e exclui
o vizinho de entrada. Vários subscritores no mesmo ramo partilham uma única cópia nesse
troço.

**RPF estrito.** Um datagrama recebido só é entregue ao recetor local e reencaminhado se vier
do vizinho de montante atual da rota (`RoutingTable.upstream_of`). Datagramas de outros
vizinhos, de fluxos sem rota, de rotas sem caminho ou do próprio fluxo do nó são descartados
e contados (`rpf_dropped`). Isto evita cópias duplicadas quando o montante muda e quebra
ciclos de dados transitórios; o custo é uma falha curta durante a troca de montante, até o
novo montante começar a enviar. O servidor só emite datagramas quando existem destinos
ativos; no cliente, os pacotes são entregues ao recetor RTP local.

**Vizinho de entrada (D26).** Cada datagrama leva no cabeçalho o id overlay do nó que o
enviou (campo `salto`); quem reencaminha substitui-o pelo seu. O recetor usa esse id, e não o
IP de origem, para saber de que vizinho veio o datagrama: um id que não é vizinho ativo é
descartado (`descartados`, sem contar como RPF). Antes (até 2026-11-10) usava-se o IP de
origem comparado com o IP da ligação TCP, o que falhou no CORE quando o emissor tinha várias
interfaces e a rota para o recetor saía por uma interface diferente da da ligação (limitação
L7). O pacote envia-se para o IP remoto da ligação TCP com o vizinho.

Formato do datagrama (versão 2, definido em `src/ott/streaming/rtp.py`):

```
"OT" (2 B) | versão = 2 (1 B) | len + origem | len + fluxo | len + salto | RTP (12 B + JPEG)
```

Cada identificador ocupa 1 byte de comprimento (1–255) seguido do texto UTF-8. Pacotes da
versão 1 (sem `salto`), truncados ou com identificadores vazios são rejeitados. Todos os nós
têm de usar a mesma versão.

**Formato fragmentado e FEC (D44; opcional, `src/ott/streaming/fragment.py`).** O cabeçalho overlay v2 e o
cabeçalho RTP não mudam. Sem opções, o emissor produz exatamente os mesmos bytes: PT 26, marker 0, um JPEG inteiro por
pacote. Com `--fragment [N]` (servidor; `N` de 64 a 1400 bytes, por omissão 1400) cada imagem segue em vários pacotes RTP,
e o payload RTP passa a ser um cabeçalho de 8 bytes (`!HBBI`, big-endian) seguido dos dados:

| Campo | Bits | Significado |
|---|---|---|
| `img` | 16 | número da imagem; começa em 1 e dá a volta |
| `idx` | 8 | índice do fragmento, `0..n-1`; no pacote de paridade, `idx = n` |
| `n` | 8 | número de fragmentos de dados da imagem, 1 a 255 |
| `tamanho` | 32 | bytes do JPEG completo, 1 a 4 MiB |

- **PT 96 (dados):** `imagem[idx*S:(idx+1)*S]`; todos os fragmentos têm `S` bytes exceto o último, que leva `marker = 1`.
- **PT 97 (paridade, só com `--fec`, que implica fragmentar):** XOR dos `n` fragmentos, cada um preenchido com zeros até
  ao tamanho do maior; segue o último fragmento (`seq + 1`), com `marker = 0`.
- Todos os pacotes de uma imagem têm o mesmo timestamp RTP e números de sequência consecutivos.
- `S` não viaja no pacote: o recetor deduz-o do comprimento de qualquer fragmento, com `n` e `tamanho`. Um fragmento
  cujos campos ou comprimento não sejam coerentes (ou cujo PT não corresponda a `idx`) é ignorado.
- O recetor monta várias imagens em paralelo, aceita qualquer ordem e ignora duplicados. Uma imagem por completar é
  abandonada ao fim de 1 s ou quando há mais de 8 pendentes, e conta em `incompletas`; a verificação só corre quando
  chega outro fragmento.
- **Recuperação:** só quando falta exatamente um fragmento de dados e chegou a paridade: XOR da paridade com os
  restantes, cortado para `S` (no último, para `tamanho - (n-1)*S`). Com duas ou mais perdas a imagem perde-se.
- O recetor deteta o modo pelo PT. Uma imagem com mais de 255 fragmentos (ou maior que 4 MiB) não é enviada (o emissor
  avisa e não gasta número de imagem).
- Os nós intermédios só leem o cabeçalho RTP e reenviam os mesmos bytes: a fragmentação e a paridade são de ponta a ponta,
  do servidor ao recetor. As estatísticas deles contam por pacote (número de sequência), não por imagem.

**Playout (D45).** É local ao cliente (`--playout`, `src/ott/streaming/playout.py`): usa o timestamp RTP e o instante em
que a imagem fica completa, e não muda o formato nem acrescenta mensagens.

Na CLI, `--publish-flow ID` anuncia e publica o MJPEG desse fluxo; `--subscribe
SERVIDOR:FLUXO` ativa a subscrição. Todos os nós do caminho têm de executar `ott` para
receber e encaminhar os datagramas. `--stats S` mostra estatísticas de receção e encaminhamento.

**Subscrição sem servidor fixo (D38).** `--subscribe FLUXO` (sem `SERVIDOR:`) pede um fluxo que pode ser publicado por
mais do que um servidor (uma réplica, como o `filme_c` do cenário 5). Não há mensagens novas: as rotas continuam por
`(servidor, fluxo)` e o cliente ativa **uma** delas com o `ACTIVATE` habitual. A escolha é local, no cliente
(`src/ott/subscriptions.py`, `SubscriptionManager`), a partir de `RoutingTable.sources_of(fluxo)`: os servidores com
caminho, do de menor latência acumulada para o pior (depois menos saltos e ID). O cliente escolhe o primeiro, mas só
quando a latência de todos os servidores conhecidos já está medida (sem ligações a valer o `unknown_link_delay` de 1 s)
ou ao fim de 10 s: no arranque, uma rota ainda calculada com uma ligação por medir parecia muito pior do que é. Se esse
deixar de ter caminho (`WITHDRAW`, queda do montante sem alternativa, rota esquecida) e outro tiver, ativa a rota do outro,
passa-lhe o recetor local e desativa a antiga (*failover*, sem esperar). Com os dois alcançáveis só troca se o outro for
melhor acima da histerese da seleção de rotas (`RoutingTable.delay_better`), com as duas latências medidas, e se a
última troca foi há pelo menos 5 s.
Sem nenhum alcançável, mantém o pedido ao último (pendente na tabela, retoma sozinho). O vídeo continua no mesmo recetor;
o servidor novo tem outro SSRC, por isso a troca conta como um recomeço (`reinicios`) e não como perdas.

### 3.7 Escolha do caminho e reação a falhas (Etapa 2)

**Métrica (D34).** A rota escolhe-se pela **menor latência acumulada** até ao servidor; o
número de saltos só desempata. Cada nó guarda, por rota, o último `ANNOUNCE` de cada vizinho
(época, saltos e atraso anunciados). O custo via um vizinho é
`(delay + custo da ligação, metric + 1)`. O custo da ligação é metade do RTT medido pelo
PING/PONG (média móvel), nunca abaixo de 0,1 ms (`min_link_delay`); numa ligação ainda sem
RTT medido vale 1 s (`unknown_link_delay`), um valor alto mas finito: no arranque, com todas
as ligações por medir, a escolha comporta-se como a contagem de saltos. Um anúncio sem
`delay` (vizinho que não o conhece) dá atraso infinito, que perde para qualquer atraso
conhecido. O custo da ligação está numa só função (`RoutingTable._link_delay`), para poder
juntar outras medições (por exemplo, perdas) sem mexer na seleção.

São candidatos válidos os vizinhos com a época atual e, para o montante atual, também a
época anterior: numa ronda nova, a primeira cópia a chegar não derruba o montante antes de
este enviar a sua. Um vizinho que está nos destinos a jusante nunca é candidato.

**Condição de viabilidade (D34, contra ciclos).** Cada nó guarda o melhor
`(atraso, saltos)` que anunciou na época mais recente que anunciou. Só servem candidatos
de uma época mais recente, ou da mesma época com `(atraso, saltos)` anunciados
**estritamente menores**. Ao longo de um caminho `(atraso, saltos)` cresce sempre (cada
ligação soma atraso e um salto), por isso um vizinho cujo caminho passe por este nó nunca é
viável, mesmo que o RTT mude sem chegar nenhum anúncio. É a condição do Babel (RFC 8966).
Sem ela, trocar só a ordem da seleção formava ciclos: o RTT para o montante sobe e um vizinho
que nos usa parece de repente mais rápido. Se o próprio montante passar a anunciar, na mesma
época, um caminho não viável, trata-se como perda do montante (ver abaixo), **exceto num nó
cujo único vizinho é o montante** (D36): esse nó não pode estar num ciclo (não tem a quem
reencaminhar nem anunciar), por isso aceita o anúncio pior e a referência de viabilidade
recomeça. Sem esta exceção, um cliente cujo montante reparasse por um caminho ligeiramente
mais lento (1,1 ms contra 1,0 ms anunciado pelo cliente, ensaio 6 no CORE em 2026-11-18)
retirava a rota e ficava sem vídeo até à ronda seguinte (defeito L11).

**Seleção** (sempre que chega um anúncio), entre os candidatos válidos e viáveis:

1. seja `D*` o menor atraso; contam como **empatados** os candidatos a menos de metade da
   histerese de `D*` (metade de `max(1 ms, 20 % de D*)`); com `D*` desconhecido, todos;
2. entre os empatados, o preferido é o de menos saltos, depois menor atraso, depois menor ID;
3. sem montante atual, fica o preferido; com montante atual, troca-se para o preferido só se
   `D*` melhorar o atraso atual mais de 20 % e mais de 1 ms (histerese), se o preferido tiver
   menos saltos (latência praticamente igual), ou em empate total (mesmos saltos e o mesmo
   atraso, por exemplo ambos desconhecidos) se tiver menor ID. Caso contrário, mantém-se.

Entre metade da histerese e a histerese completa nenhum dos lados troca: um RTT a oscilar à
volta de um limiar não faz o montante alternar. Em redes com RTT abaixo de 1 ms (CORE sem
`netem`) os caminhos ficam empatados e decidem os saltos.

O nó propaga o anúncio (a todos menos o emissor e o seu montante) quando o montante escolhido
traz uma época que o nó ainda não anunciou, quando o montante muda ou quando muda o número de
saltos; ou seja, normalmente uma vez por ronda. **O nó anuncia a época do anúncio do montante
que usa:** se uma época nova chega primeiro por outro vizinho e o montante atual se mantém, a
época nova só é propagada quando chegar a cópia do montante. Anunciá-la com o caminho antigo
tornaria esse montante inviável e obrigaria a trocar para a primeira cópia. O campo `delay`
só é incluído quando é conhecido (finito).

**Perda do montante** (queda da ligação, `WITHDRAW` vindo do montante ou anúncio do montante
que deixou de ser viável):

1. *Reparação rápida.* Escolhe-se, como na seleção, entre os candidatos válidos e **viáveis**
   (condição acima): o de menor latência. Se houver, o ramo passa para ele (`ACTIVATE`) e o
   novo anúncio é propagado, sem `WITHDRAW`.
2. *Retirada.* Sem alternativa viável, a rota fica sem caminho: os candidatos e os destinos a
   jusante são apagados (os subscritores locais ficam pendentes) e o nó envia `WITHDRAW` a
   todos os vizinhos. Quem o recebe retira esse vizinho dos candidatos; só se o emissor for o
   seu montante é que repete o procedimento, pelo que a retirada desce pela árvore.
3. Se o `WITHDRAW` veio do montante (ainda ligado) e havia procura, o nó envia-lhe também
   `DEACTIVATE`, para não ficarem destinos órfãos.

**Épocas depois de uma retirada (D27).** Uma rota que este nó retirou (`WITHDRAW`) guarda a
época em que a retirou e, durante uma retenção de `route_ttl` segundos, só aceita anúncios de
uma época **maior**. Os anúncios da época retirada ou anteriores que ainda estejam em trânsito
são ignorados: aceitá-los podia formar um ciclo fantasma entre nós sem caminho, que só o tempo
de vida desfazia (L9, visto no CORE). O servidor começa as épocas na hora do arranque em
milissegundos, por isso um servidor reiniciado anuncia épocas maiores do que as retiradas e é
aceite logo. Ao fim da retenção a rota volta a aceitar qualquer época (cobre um servidor
reiniciado com o relógio atrasado). Uma rota com caminho continua a rejeitar épocas antigas.
Depois de uma retirada, o caminho é reaprendido na ronda de anúncio seguinte (até
`--announce-interval`). Os nós a jusante voltam a pedir o fluxo (`ACTIVATE`) quando
reaprendem o caminho.

**Tempo de vida (rede de segurança).** Cada candidato guarda a hora da última receção; uma
cópia repetida também a renova. Um candidato sem anúncios há mais de `route_ttl` segundos
(`--route-ttl`, por omissão 6 × `--announce-interval` = 30 s) é esquecido. Se era o montante,
o nó segue o procedimento da perda do montante (reparação rápida ou `WITHDRAW`), enviando-lhe
`DEACTIVATE` se havia procura. Cobre casos em que a retirada não chegou (por exemplo, uma
ligação que caiu a meio da cascata). A verificação corre numa thread da tabela, de
`route_ttl / 4` em `route_ttl / 4` segundos (no máximo 1 s). As rotas originadas no próprio nó
nunca expiram.

```
servidor S1 morre ──> O2 (vizinho) perde o montante, sem alternativa ──WITHDRAW──> O3, O7
O3: montante era O2 ──> sem alternativa ──WITHDRAW──> O4, O5 ...   (desce pela árvore)
S1 reinicia (época = hora do arranque, > retirada) ──ANNOUNCE──> O2 (aceita) ──> O3 ... ──> clientes
clientes ──ACTIVATE──> ... ──> S1                                     (ramos reabertos)
```

### 3.7b Porque o `ANNOUNCE` não leva TTL de mensagem

O anúncio não tem campo TTL nem limite de saltos: a inundação termina porque cada nó só reenvia quando aprende algo novo
(época mais recente, troca de montante ou mudança de saltos), nunca devolve o anúncio ao emissor nem ao montante, ignora
cópias repetidas e antigas e só aceita candidatos viáveis (D34). Num ciclo, o anúncio voltaria com métrica pior e não seria
reenviado. O `route_ttl` (§5) é outra coisa: o tempo de vida de um candidato sem anúncios, não de uma mensagem. Na
terminologia do enunciado, a «Origem» de uma rota (ex.: O1 em O2) é o campo `upstream` (o montante); `origin` no código é o
servidor, e o «Custo» é a latência acumulada (`delay`) com os saltos (`metric`) a desempatar.

### 3.8 Teste dos percursos (Etapa 3)

Implementação: `src/ott/routetest.py` (`RouteTester`). O servidor gera, com `--route-test S`, um `ROUTE_TEST` por
fluxo que publica a cada `S` segundos (por omissão não gera; todos os nós o reencaminham sempre). Segue a
**mesma árvore do vídeo**, isto é, os destinos ativos da rota, por isso um ramo sem clientes não o recebe.

```
S1 (origem)            O2                       C1 (cliente)
 |-- ROUTE_TEST path=[S1] -->|                       |
 |                           |-- path=[S1,O2] ------>|   (só pelos destinos ativos de O2)
 log: caminho S1             log: caminho S1>O2      log: caminho S1>O2>C1 (2 saltos): entregue ao cliente local
```

- `seq` numera os testes de cada `(servidor, fluxo)` (recomeça em 1 se o servidor reiniciar); `path` acumula os ids.
  Cada nó junta o seu id **antes** de reenviar e envia a cópia nova (com `src` = o seu id) a cada destino ativo, exceto
  ao emissor.
- Um nó só aceita o `ROUTE_TEST` do seu **vizinho de montante** para essa rota (como o RPF do plano de dados); noutro
  caso descarta-o e conta-o em `RouteTester.dropped`. Descarta também (com um aviso) um caminho que já contém o seu id
  (ciclo) ou que chegou a 64 ids.
- Cada nó que o aceita regista uma linha de log `ROUTE_TEST S1:filme_a #4 caminho S1>O2>C1 (2 saltos): ...`
  e guarda um `RouteTestResult` (caminho, saltos, se foi entregue a um cliente local, para quem seguiu) em
  `RouteTester.results`, onde os testes o leem. Com `--live` ou `--log-traffic` estas linhas ficam escondidas (como as
  das rotas) e voltam com `-v`.
- Não compara relógios: valida o **caminho** e a existência da árvore; o atraso de cada ligação é o RTT do PING/PONG.
- Não altera a tabela de rotas (só a lê) e não há retransmissão: um teste perdido é substituído pelo seguinte.
- Compatibilidade: um nó antigo (sem handler) ignora o tipo `ROUTE_TEST` sem fechar a ligação.

### 3.9 Relatórios do recetor (`RECEIVER_REPORT`, D46; opcional)

Implementação: `src/ott/feedback.py` (`ReceiverReporter` no cliente, `ReportRelay` nos outros nós). Inspirado nos *receiver reports* do RTCP (RFC 3550), mas enviado como mensagem de controlo (TCP)
e encaminhado salto a salto até ao servidor, no sentido contrário ao do vídeo. Só o envia um cliente arrancado com
`--receiver-report S` (segundos; 0, a omissão, desliga).

| Campo | Tipo/semântica |
|---|---|
| `server_id`, `flow` | identificam a rota (1 a 255 caracteres imprimíveis, tal como `client`) |
| `client` | id do cliente que gera o relatório (o do nó, ou o de `--subscriber-id`) |
| `ssrc` | inteiro ≥ 0, fonte RTP a que o relatório se refere |
| `fraction_lost` | número de 0 a 1, fração de pacotes perdidos desde o relatório anterior |
| `lost` | inteiro ≥ 0, pacotes perdidos acumulados na emissão atual (esperados − recebidos) |
| `highest_seq` | inteiro ≥ 0, número de sequência mais alto recebido na emissão atual, estendido |
| `jitter` | número de 0 a 3600, em segundos (RFC 3550) |
| `hops` | inteiro ≥ 0; o cliente envia 0 e cada nó que o reenvia soma 1 |
| `frames`, `frames_lost`, `recovered` (opcionais) | inteiros ≥ 0, contagens por imagem na emissão atual (entregues, perdidas, recuperadas pela paridade) |

- Os contadores são inteiros abaixo de 2^63; um relatório fora destes limites é recusado.
- Todas as contagens são **por emissão** (SSRC): recomeçam quando o servidor reinicia. `fraction_lost` refere-se só ao
  intervalo desde o relatório anterior.
- O cliente envia um relatório por fluxo ao seu montante para a rota (`upstream_of(server_id, flow)`); um fluxo ainda sem
  pacotes ou sem montante é saltado.
- Os nós reencaminham-no sempre, mesmo arrancados sem `--receiver-report`.
- Cada nó só o aceita de um vizinho que esteja nos destinos ativos da rota (`active_destinations`), incrementa `hops`
  (descarta-o se chegar a 64, `MAX_PATH`) e reenvia-o ao seu montante. O `src` é o do vizinho que reenvia; `client`
  mantém-se.
- O servidor guarda o último relatório por `(fluxo, cliente)` (no máximo 256; esquece o atualizado há mais tempo e os com mais de 300 s) e
  mostra-o em `reports[]` do `status.json`: `origin`, `flow`, `client`, `loss_pct` (a `fraction_lost` em percentagem),
  `lost`, `jitter_ms`, `frames`, `frames_lost`, `recovered`, `hops` e `age_s` (segundos desde a receção).
- Não altera a tabela de rotas e não há confirmação nem retransmissão: o relatório seguinte substitui o perdido.
- **Compatibilidade:** o tipo não existe nas versões anteriores (incluindo a do `main`), e um nó dessas versões fecha a
  ligação ao recebê-lo (o `ROUTE_TEST` é diferente: o tipo já estava reservado). Por isso está desligado por omissão; para
  o ligar, todos os nós do caminho têm de ser desta versão.

## 4. Interface para os outros módulos (`OverlayNode`)

| Chamada | Efeito |
|---|---|
| `register_handler(tipo, fn)` | `fn(node, vizinho_id, msg)` para mensagens desse tipo (rotas, ROUTE_TEST, ...); `vizinho_id` é o ID (string) do vizinho emissor |
| `send(id, msg)` / `broadcast(msg, exclude=())` | envio a um vizinho / a todos menos os excluídos |
| `neighbor_ids()` | vizinhos ativos (lista ordenada) |
| `on_neighbor_up(fn)` / `on_neighbor_down(fn)` | `fn(node, id)` quando um vizinho liga / cai; correm nas threads do nó, têm de ser curtos |
| `rtt(id)` / `rtts()` | RTT em **segundos** (média móvel) de um vizinho / de todos os que já têm amostra; `None` se ainda não há |

## 5. Parâmetros

| Parâmetro | Valor por omissão | Significado |
|---|---|---|
| `keepalive` | 2 s | intervalo entre PING |
| `dead_after` | 6 s | silêncio máximo antes de declarar o vizinho morto |
| `retry_interval` | 2 s | intervalo entre tentativas de ligar a vizinhos em falta |
| `CONNECT_TIMEOUT` / `HANDSHAKE_TIMEOUT` | 3 s | ligar TCP / completar o HELLO |
| `min_neighbors` (X) | 0 | mínimo de vizinhos; 0 desativa os substitutos |
| `replace_interval` | 5 s | défice de vizinhos tolerado antes (e entre) pedidos REPLACE |
| `substitute_wait` | 10 s | tempo que um substituto tem para ligar |
| `DUPLICATE_GRACE` | 3 s | tempo para a ligação vencedora chegar depois de o vizinho fechar uma duplicada |
| `--announce-interval` | 5 s | intervalo entre rondas de `ANNOUNCE`; igual em todos os nós |
| `--route-test` | 0 (não gera) | intervalo (s) entre `ROUTE_TEST` gerados pelo servidor, por fluxo publicado |
| `--fragment [N]` / `--fec` | desligados | fragmentos de `N` bytes (64 a 1400) e paridade XOR, no servidor (§3.6) |
| `--playout adaptive\|MS` / `--playout-k` | desligado / 4 | buffer de playout no cliente (atraso fixo até 2000 ms) |
| `--receiver-report` | 0 (não envia) | intervalo (s) entre relatórios do recetor (§3.9) |
| `--route-ttl` (`route_ttl`) | 6 × intervalo (30 s) | tempo sem anúncios ao fim do qual um candidato é esquecido; tem de ser maior que o intervalo |
| `delay_hysteresis` / `delay_min_gain` | 20 % / 1 ms | melhoria mínima de latência para trocar de montante; metade disto conta como empate (decidem os saltos) |
| `min_link_delay` | 0,1 ms | custo mínimo de uma ligação (RTT/2 abaixo disto conta como 0,1 ms) |
| `unknown_link_delay` | 1 s | custo de uma ligação ainda sem RTT medido |

## 6. Limitações conhecidas

- Subscrição sem servidor fixo (D38): o cliente só troca de servidor quando o seu deixa de ter caminho na tabela de
  rotas, por isso uma falha que não chega ao controlo (o servidor deixa de emitir mas continua a anunciar) não provoca a
  troca; o vídeo dos dois servidores tem de ser o mesmo conteúdo com o mesmo nome de fluxo (o sistema não o verifica).
- Cada nó tem **um só endereço** no ficheiro de topologia; um nó com várias interfaces (router) só
  é contactável pelo IP escolhido. Funciona porque basta um lado alcançar o outro.
- O bootstrapper só sabe que um nó está vivo porque se registou ou pediu substitutos; não o expira.
- O ficheiro de topologia é estático: um nó novo tem de existir no ficheiro.
- Não há autenticação nem cifra no controlo.
- Rotas (Etapa 2): a métrica é só a latência (RTT/2 por ligação, medida por TCP): perdas,
  jitter e largura de banda não contam; depois de anunciar uma época, um caminho mais rápido
  mas que anunciou mais do que este nó nessa época só é adotado na época seguinte (condição de
  viabilidade, D34); uma troca de montante provoca uma falha curta no vídeo (RPF estrito); depois de um `WITHDRAW` sem
  alternativa, os ramos só reabrem quando o caminho é reaprendido (até um intervalo de
  anúncio); todos os nós têm de usar o mesmo `--announce-interval`; `ACTIVATE`/`DEACTIVATE`
  não têm confirmação; o servidor não conhece os clientes individuais (subscrições agregadas).
- Extras de streaming (D44–D46): a paridade recupera um só fragmento por imagem; `incompletas` só atualiza quando chega
  outro fragmento; os nós intermédios contam `perdidos` por pacote e sobrestimam com reordenação; cada recálculo do
  offset de playout dá um pequeno salto.
- O vizinho de entrada de um datagrama UDP é identificado pelo id no campo `salto` (D26),
  sem autenticação: um nó pode declarar o id de outro.

## 7. Modelo de estado das rotas (Etapa 2)

A estratégia decidida para a Etapa 2 é a **Estratégia 1 do enunciado**: anúncios periódicos
do servidor, propagados por inundação controlada; os clientes ativam a rota quando pedem o
fluxo. Esta secção descreve o estado local que cada nó mantém por rota.

Cada entrada é identificada por `(servidor, fluxo)` e contém:

| Campo | Significado |
|---|---|
| `origin` | identificador do servidor que origina o fluxo |
| `flow` | identificador do conteúdo/stream multimédia transmitido (por exemplo, `filme_a` ou `camera_sala`) |
| `metric` | número de saltos até ao servidor (desempate); `inf` quando a rota está sem caminho |
| `delay` | latência acumulada estimada (s), soma do custo de cada ligação (RTT/2); métrica principal; `inf` se desconhecida |
| `feasibility` | melhor `(época, atraso, saltos)` anunciado por este nó na última época que anunciou; referência da condição de viabilidade (D34) |
| `upstream` | vizinho escolhido em direção ao servidor; `None` no servidor ou sem caminho |
| `epoch` | ronda de anúncio mais recente conhecida para esta rota |
| `candidates` | último anúncio (época, saltos, atraso) de cada vizinho; o montante é escolhido entre eles |
| `destinations` | conjunto de vizinhos a jusante que pediram o fluxo |
| `state` | `inativa` ou `ativa`; ativa quando há subscritores locais/a jusante e caminho válido |

O par `(origin, flow)` identifica uma transmissão: o mesmo servidor pode oferecer vários
conteúdos, e servidores diferentes podem usar o mesmo identificador de fluxo sem colisão.
O modelo está em `src/ott/routing.py` como `RouteEntry` e `RoutingTable`, indexada por
`(origin, flow)`. A tabela oferece operações `get`, `put` e `remove`; `attach(node)` instala
os handlers de `ANNOUNCE`, `ACTIVATE`, `DEACTIVATE` e `WITHDRAW`. O publicador guarda a rota
local com métrica e atraso zero. Nos recetores, o montante é escolhido entre os candidatos
como descrito em §3.7. `ACTIVATE`/`DEACTIVATE` acrescentam ou retiram o
vizinho emissor de `destinations` e são encaminhadas unicast pelo `upstream`, com o nó que
reencaminha como `src`. Cada nó propaga `ACTIVATE` apenas quando a procura (subscritores
locais ou destinos) passa de zero para um e `DEACTIVATE` quando volta a zero. O cliente usa
`RoutingTable.activate(node, server_id, flow)` e `deactivate(...)`; por omissão, o ID overlay
local identifica o subscritor local. Estas mensagens não têm confirmação de entrega.

### 7.1 Campos das mensagens de rota

Os campos seguintes são obrigatórios em `data`; o envelope mantém o formato comum
`{type, src, data}`. `src` identifica o vizinho que enviou esta cópia da mensagem e pode
mudar a cada salto. Os identificadores estáveis do servidor, conteúdo e cliente seguem nos
campos de `data`.

| Tipo | Campo | Tipo/semântica |
|---|---|---|
| `ANNOUNCE` | `server_id` | ID do nó servidor que origina o fluxo |
|  | `flow` | identificador estável do conteúdo/stream anunciado |
|  | `epoch` | inteiro positivo, crescente por servidor e fluxo a cada ronda de anúncio |
|  | `metric` | número finito ≥ 0; o servidor anuncia 0 e cada salto acrescenta 1 |
|  | `delay` (opcional) | número finito ≥ 0, em segundos; o servidor anuncia 0 e cada nó soma o custo da ligação por onde recebeu (RTT/2, mínimo 0,1 ms, 1 s sem RTT medido); ausente = desconhecido. É a métrica principal (D34) |
|  | `epoch` (no reencaminhamento) | a época do anúncio do montante usado, que pode ser anterior à mais recente que o nó já viu (D34) |
| `WITHDRAW` | `server_id`, `flow` | identificam a rota que o emissor deixou de conseguir alcançar |
|  | `epoch` | inteiro positivo; última época conhecida pelo emissor (informativo) |
| `ACTIVATE` | `server_id`, `flow` | identificam a rota pedida; o ramo é o do vizinho emissor |
|  | `subscriber_id` (opcional) | string não vazia; só informativo (quem abriu o ramo) |
| `DEACTIVATE` | `server_id`, `flow` | identificam o ramo que o vizinho emissor está a fechar |
|  | `subscriber_id` (opcional) | string não vazia; só informativo |

Um anúncio é identificado por `(server_id, flow, epoch)`. Vários anúncios com a mesma
identidade podem chegar por caminhos diferentes; cada um atualiza o candidato do vizinho
emissor e o montante é reavaliado (§3.7). Numa rota com caminho, uma época inferior à já
guardada é antiga e é ignorada; numa rota retirada por este nó, também a época retirada é
ignorada até ao fim da retenção (§3.7). O servidor inicia `epoch` na hora do arranque em
milissegundos e incrementa-o uma unidade por ronda e por fluxo, para que um servidor
reiniciado tenha épocas maiores do que as anteriores. Só o relógio do próprio servidor conta:
os nós não comparam relógios entre si.

Cada vizinho conta no máximo uma vez nos destinos de uma rota. Repetir `ACTIVATE` não cria
um ramo adicional; repetir `DEACTIVATE` é inofensivo. Localmente, cada `subscriber_id` conta
uma vez em `local_subscribers`. O servidor não conhece os clientes individuais, apenas os
ramos que lhe pedem o fluxo.

Os validadores de `src/ott/protocol.py` aplicam estes campos tanto no envio como na receção.
Os testes de esquema estão em `tests/test_protocol.py`. O tratamento das mensagens está em
`src/ott/routing.py`; a integração de dados e os ensaios pendentes estão descritos em
no relatório.
