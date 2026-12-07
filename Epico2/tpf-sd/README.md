# Sprint E2-04 — Manutenção da replicação, manifesto e recuperação

Este README cobre o trabalho completo: E2-03 (comunicação, colocação e escrita replicada) e E2-04 (reconciliador, manifesto, recuperação, ArquivoCheck e ensaios).

**Requisito:** JDK 25 LTS para compilar e executar o líder e as réplicas.

O líder (`tpf-lider`) corre o `LeaderBot` (JDA) e um hub pub/sub sobre WebSocket (`PubSubHub`) no mesmo processo. As réplicas (`tpf-replica`) são processos independentes que se registam com um token de uso único, autenticam-se por desafio-resposta Ed25519, enviam heartbeats e guardam apenas bytes cifrados (`.bin` e `.hdr`). Nunca recebem a master key, o catálogo nem registos em claro.

## Estrutura

```
Epico2/tpf-sd/
  tpf-lider/    Wire, Placement, ReplicaRegistry, HeartbeatMonitor, Catalog, EntradaCatalogo,
                EstadoReplica, EstadoChunk, PubSubHub, ReplicationManager, RegistoManager, LeaderBot,
                ChunkCrypto, Roteador, PedidoHub, Reconciler, Recovery, ArquivoCheck ...
  tpf-replica/  ReplicaService (só usa o JDK)
```

## Como lançar

**Líder** (PowerShell, na pasta `tpf-lider`):

```powershell
$env:DISCORD_TOKEN = "<token do bot>"
$env:DISCORD_GUILD_ID = "<id do servidor>"
mvn compile org.codehaus.mojo:exec-maven-plugin:3.1.0:java "-Dexec.mainClass=tpf.LeaderBot"
```

Para ver `HUB a escutar na porta 8765` e `LeaderBot online!`. O token do bot nunca é gravado em ficheiros do repositório.

**Réplicas** (uma por terminal, na pasta `tpf-replica`):

```powershell
javac -d out src\main\java\tpf\ReplicaService.java

# 1.º arranque: token obtido com /replica-token (válido 10 min, uso único)
java -cp out tpf.ReplicaService r1 ws://127.0.0.1:8765 10485760 <TOKEN>

# arranques seguintes: só OLA;id
java -cp out tpf.ReplicaService r1 ws://127.0.0.1:8765 10485760
```

Para lançar **N réplicas**: repetir o comando com ids diferentes (`r1`, `r2`, ..., `rN`), cada uma num terminal próprio e, no 1.º arranque, com um token novo. Cada réplica cria `dados-<id>/` (chaves, `.bin`, `.hdr`) e `eventos-<id>.txt` na pasta onde é lançada. No PowerShell, os argumentos `-D` têm de levar aspas: `java "-Dtpf.falha.hashErrado=true" -cp out ...`.

**Parâmetros** (classe `Wire`, todos configuráveis com `-Dtpf.*`): `tpf.porto=8765`, `PERIODO_HB_MS=2000`, `SUSPEITA_MS=6000`, `MORTA_MS=10000`, `TOKEN_VALIDADE_MS=600000`, `R=3`, `W_MIN=2`, `ACK_TIMEOUT_MS=4000`, `MAX_RONDAS=3`, `MARGEM_BYTES=65536`, `ALFA=1.0`, `BACKOFF_MIN_MS/BACKOFF_MAX_MS=1000/30000`. **Novos na E2-04:** `RECONCILIACAO_MS=5000` (`tpf.reconciliacao`), `MANIFESTO_MS=30000` (`tpf.manifesto`, justificado abaixo), `ESPERA_MANIFESTO_MS=10000` (`tpf.esperaManifesto`), `REPARACOES_POR_RONDA=20` (`tpf.reparacoes`), `DESAFIOS_POR_CHUNK=8`, `DESAFIO_BYTES=1024`. Mantêm-se `SELAGEM_MS=5000`, `CHUNK_MAX_BYTES=65536`, `PAD_BYTES=4096`. Acrescentámos `ESPERA_REPLICAS_RECUPERACAO_MS=45000` (espera da recuperação total pelas réplicas, ver ensaio 11(a)). A maioria e os ACK necessários são calculados: `⌊R/2⌋+1` e `max(W_MIN, ⌊R/2⌋+1)`.

**Falhas introduzidas de propósito** (só na réplica): `-Dtpf.falha.hashErrado=true` (ACK com hash errado) e `-Dtpf.falha.idErrado=<id>` (ACK com o id de outra réplica). **Falhas da E2-04** (todas desligadas por omissão): no líder `-Dtpf.falha.semReserva` (1), `chunkIdClaro` (2), `soVivas` (4), `primeiroManifesto` (5), `nonceZero` (6); na réplica `-Dtpf.falha.ackAntes` (3, com `ackAntesAtrasoMs=5000`).

## Tópicos

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | só a réplica `<id>` | pedidos dirigidos (`STORE`, `FETCH`, `DELETE`, `MANIFESTO`, `POSSE?`, `INVENTARIO?`) |
| `tpf-ctl` | líder | todas as réplicas | difusões `MANIFESTO?` e `INVENTARIO?` (recuperação total) |
| `tpf-lider` | réplicas | líder (em processo, sem rede) | `HB`, `INVENTARIO`, `ACK`, `DATA`, `MANIFESTO`, `POSSE` |

## Formato das mensagens

Texto, campos separados por `;`, binários em Base64.

| Mensagem | Sentido | Formato |
|---|---|---|
| `OLA` (1.º registo) | réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` |
| `OLA` (seguintes) | réplica → hub | `OLA;<id>` |
| `DESAFIO` | hub → réplica | `DESAFIO;<nonceB64>` (32 bytes de `SecureRandom`, novo em cada ligação) |
| `PROVA` | réplica → hub | `PROVA;<id>;<assinaturaB64>` sobre `"tpf-registo\|" + id + "\|" + nonceB64` (UTF-8, Ed25519) |
| `SUB` | réplica → hub | `SUB;<topico>` (só `tpf-r-<o seu id>` e `tpf-ctl`) |
| `PUB` | réplica → hub | `PUB;<topico>;<mensagem>` (só `tpf-lider`) |
| `HB` | réplica → líder | `HB;<id>;<usados>;<quota>;<versaoManifesto>` a cada `PERIODO_HB_MS` |
| `INVENTARIO` | réplica → líder | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` após cada ligação |
| `STORE` | líder → réplica | `STORE;<chunkId>;<hdrB64>;<binB64>` |
| `ACK` | réplica → líder | `ACK;<id>;<chunkId>;<sha256>` |
| `FETCH` | líder → `tpf-r-<id>` | `FETCH;<pedido>;<chunkId>` |
| `DATA` | réplica → líder | `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` |
| `DELETE` | líder → `tpf-r-<id>` | `DELETE;<chunkId>` |
| `MANIFESTO` | líder → réplica; réplica → líder (resposta) | `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` |
| `MANIFESTO?` | líder → `tpf-ctl` | `MANIFESTO?;<pedido>` |
| `INVENTARIO?` | líder → `tpf-r-<id>` ou `tpf-ctl` | `INVENTARIO?;<pedido>` |
| `INVENTARIO` | réplica → líder | `INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,...` (espontâneo após cada ligação: pedido `-`) |
| `POSSE?` | líder → `tpf-r-<id>` | `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` |
| `POSSE` | réplica → líder | `POSSE;<replica>;<pedido>;<sha256(nonce \|\| bytes)>` |

**Ficheiros.** `replicas.txt`: `id;chavePublicaB64`. `catalogo.txt`: `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` (réplicas separadas por vírgulas; estados `SELADO` e `DURAVEL`; *subreplicado* é derivado de `copias < R`, não é um estado). Ambos são reescritos com ficheiro temporário + `ATOMIC_MOVE`. O `chunkId` é o SHA-256 em hex do `.bin` (ciphertext + tag GCM); o salt e o nonce vão no `.hdr`.

**Ficheiros da E2-04.** Líder: `registos.log` (registos em claro, só no líder), `selados/`, `desafios.txt` (`chunkId;inicio;comprimento;nonceB64;esperado;usado`), `manifesto.versao` (versão do manifesto, persistida). Réplica: `manifesto.bin` + `manifesto.meta` + `manifesto.versao` (só a versão mais alta, escrita atómica), `quota.txt`, `eventos-<id>.txt`.

**Formato do manifesto.** O conteúdo é o catálogo completo em texto UTF-8: uma linha por chunk, no mesmo formato do `catalogo.txt` (`chunkId;lsnDe;lsnAte;tamanho;replica1,replica2,...;estado`), por ordem de inserção (`Catalog.paraManifesto`; `Catalog.deManifesto` faz o inverso). É cifrado com o mesmo `ChunkCrypto` dos chunks: conteúdo `[int comprimento][texto][padding]` (padding a múltiplos de `PAD_BYTES`), chave por HKDF-SHA256 com salt novo, AES-256-GCM com aad `"tpf-v1" + versaoChave + salt + nonce`. O `chunkId` do manifesto é o SHA-256 do texto cifrado. Na mensagem `MANIFESTO` segue a `versao` (inteiro crescente, em claro, para a réplica comparar sem decifrar). Um catálogo vazio é um manifesto válido.

**Eventos no líder:** `STORE <chunkId> -> <id>`, `ACK <chunkId> <id>`, `ACK-REJEITADO <chunkId> <id> <motivo>`, `DURAVEL <chunkId>`, `SUBREPLICADO <chunkId> <n>/<R>`, `RONDA <chunkId> <k>`, `ESTADO <id> <antigo> -> <novo>`. **Novos eventos do líder (E2-04):** `REPARACAO;<chunkId>;<origem>;<destino>`, `EXCESSO`, `REMOVIDO`, `POSSE_FALHOU;<chunkId>;<replica>`, `COPIA_EM_FALTA;<chunkId>;<replica>`, `INTEGRIDADE;<chunkId>;<replica>`, `MANIFESTO;<versao>`, `MANIFESTO_RECEBIDO`, `MANIFESTO_IGNORADO`, `MANIFESTO_ESCOLHIDO`, `REGRESSO`, `RECUPERADO;<de>;<ate>;<n>`, `ERRO;...`. **Na réplica:** `REMOVIDO`. **Eventos na réplica** (`eventos-<id>.txt`): `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO`.

## Protocolo de registo (resumo)

1. Um admin gera um token com `/replica-token` (resposta efémera, só visível a quem executou) e entrega-o manualmente.
2. A réplica liga-se e envia `OLA` (com chave e token no 1.º registo). O hub responde com `DESAFIO`; a réplica assina e envia `PROVA`.
3. O hub verifica a assinatura com a chave de `replicas.txt` (ou a recebida no `OLA`, no 1.º registo). **Só depois de uma PROVA válida** o token é consumido e a réplica gravada.
4. Estado por ligação: `NOVA → DESAFIADA → AUTENTICADA`. Qualquer mensagem fora de ordem, `SUB`/`PUB` em tópicos não permitidos, ou `OLA` com id registado e chave diferente desliga o cliente e regista `ERRO`.

## Caminho de escrita replicada

Depois de o chunk ser selado e gravado em `selados/`, o `RegistoManager` avisa o `ReplicationManager`, que:

1. adiciona o chunk ao catálogo como `SELADO`;
2. chama `reserveAndChoose(chunkId, tamanho, R, {})` (escolha e reserva na mesma secção sincronizada). Se devolver menos de R réplicas, regista `SUBREPLICADO` e envia às disponíveis;
3. publica `STORE` em `tpf-r-<id>` de cada escolhida;
4. aceita um `ACK` só se o hash for igual ao `chunkId`, o `<id>` da mensagem for igual ao **id autenticado da ligação** e essa réplica tiver recebido o `STORE`;
5. passa o chunk a `DURAVEL` quando os ACK válidos são `≥ max(W_MIN, ⌊R/2⌋+1)`;
6. ao fim de `ACK_TIMEOUT_MS`, liberta as reservas pendentes e repete `reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas)` até ter R cópias ou esgotar `MAX_RONDAS`. Isto continua mesmo com o chunk já `DURAVEL`.

A colocação (`Placement`) é rendezvous hashing ponderado: pontuação `livre^α / −ln(u)`, com `u` dos primeiros 53 bits de `SHA-256(chunkId + "|" + replicaId)` mapeados para `]0,1[`. Só entram réplicas não excluídas com `livre ≥ tamanho + MARGEM_BYTES`. O resultado é determinístico para o mesmo chunk e o mesmo estado.

## Concorrência

Fontes de threads: eventos JDA, thread `rajada`, temporizador de selagem (`selagem-chunks`), agendador do líder (`lider-agendador`: `HeartbeatMonitor`, `ACK_TIMEOUT_MS`, trabalho de `chunkSelado`) e threads de trabalho do Java-WebSocket (callbacks do hub). Na réplica: thread do `java.net.http.WebSocket` e agendador do heartbeat.

| Estrutura partilhada | Threads que lhe acedem | Sincronização |
|---|---|---|
| `ReplicaRegistry` (réplicas, reservas, monitores) | WebSocket (`HB`, `ACK` → `confirmarReserva`), `HeartbeatMonitor`, agendador (`reserveAndChoose`, `libertar`), JDA (`/estado`, `/replica-remover`) | todos os métodos `synchronized` no registo; `snapshot()` devolve cópias imutáveis, por isso o `/estado` não segura o lock |
| `Catalog` (entradas, `catalogo.txt`) | agendador (`adicionar`, `copias`), WebSocket (`confirmar`), JDA (contagens) | todos os métodos `synchronized`; `gravarAtomico` corre dentro do lock; entradas imutáveis |
| `ReplicationManager.chunks` (estado por chunk) | agendador (`chunkSelado`, `expirar`), WebSocket (`ack`) | `synchronized(this)`. Ordem de locks: `ReplicationManager → ReplicaRegistry / Catalog`, nunca ao contrário (sem deadlock) |
| `PubSubHub` (`subscricoes`, `tokens`, `sessoes`, `ligacoes`) | WebSocket (callbacks), JDA (`gerarToken`, `revogar`), agendador (`publish`) | `ConcurrentHashMap`; `tokens.remove` é atómico (dois clientes não consomem o mesmo token) |
| `replicas.txt` e mapa `registadas` | WebSocket, JDA (`revogar`) | `lockFicheiro` |
| `RegistoManager` (LSN, chunk aberto) | JDA, thread `rajada`, temporizador de selagem | `registar` e `selarChunkAberto` `synchronized`; o ouvinte de selagem só agenda trabalho noutra thread |
| Réplica: `usados` | WebSocket (`STORE`), heartbeat | `lockEspaco`; `eventos-<id>.txt` com `lockEventos` |

`ReplicationManager.ronda` publica na rede com o seu lock tomado; é aceitável porque o envio é assíncrono e curto.

**Acrescentado na E2-04.** Quatro fontes de concorrência sobre catálogo e registo de réplicas: o reconciliador (`reconciliador`, `ScheduledExecutorService` próprio), o processamento de `ACK`/`INVENTARIO`/`POSSE`/`DATA`/`MANIFESTO` nas threads do hub, a selagem e a recuperação (JDA/arranque).

| Estrutura partilhada | Threads | Sincronização |
|---|---|---|
| `Reconciler.desafios` / `desafios.txt` | reconciliador (`desafiarPosse`), selagem (pré-cálculo), hub (`POSSE`) | `lockDesafios`; cada desafio é marcado usado antes de ser enviado |
| Publicação do manifesto (versão, `geracaoPublicada`, tempo) | reconciliador, comandos | `lockManifesto`; `Catalog.snapshotManifesto()` devolve, sob o lock do catálogo, a `geracao` e os bytes do mesmo instante |
| `PedidoHub` (pedido → resposta pendente) | recuperação/reconciliador (espera), hub (resposta) | mapa concorrente; resposta atrasada ou de outra réplica é descartada |
| Estado por chunk em escrita/reparação | agendador, hub (`ACK`), reconciliador | `ReplicationManager.emCurso(chunkId)` (sob o lock do `ReplicationManager`): o reconciliador salta chunks em escrita/ACK/reparação |

**Como se evita que o reconciliador leia o catálogo a meio de um `ACK`:** (1) o `ACK` válido acrescenta a réplica ao `Catalog` num único método `synchronized` (`confirmar`/`adicionarReplica`), e as leituras do reconciliador (`copias`, `copiasNaoMortas`, `todasEntradas`) usam o mesmo monitor, por isso nunca vêem uma entrada a meio; as entradas são imutáveis (`List.copyOf`). (2) Para o caso mais subtil — o reconciliador contar 2/3 enquanto o terceiro `ACK` ainda está a chegar e lançar uma reparação duplicada — o reconciliador ignora qualquer chunk para o qual `emCurso(chunkId)` seja verdadeiro, e a reparação usa o mesmo caminho de ACK (mesmo lock). (3) Ordem de locks fixa: `ReplicationManager → ReplicaRegistry / Catalog`, nunca ao contrário. O manifesto usa um *snapshot* atómico (`geracao` + bytes no mesmo lock), por isso nunca é publicado um catálogo parcial.

**MANIFESTO_MS = 30 000 ms — justificação.** O manifesto já é publicado logo que o catálogo muda (`geracao` diferente), por isso o temporizador é só uma rede de segurança para as réplicas que estiveram em baixo ou perderam uma publicação. Cada publicação envia o catálogo cifrado a todas as réplicas vivas (custo proporcional ao nº de chunks): 30 s é muito maior que a ronda (5 s) e evita esse custo constante, e é ainda da ordem de grandeza da deteção de falha (`MORTA_MS` = 10 s), logo uma réplica que regresse fica no máximo ~30 s desatualizada. Valores pequenos (≤ 5 s) só gastam rede; valores grandes (minutos) deixariam as réplicas com manifestos antigos e, num desastre do líder, só o inventário cobriria as alterações recentes.

**Janela de durabilidade.** Um registo só é duradouro quando o seu chunk foi selado e tem ≥ `max(W_MIN, ⌊R/2⌋+1)` = 2 `ACK` válidos. O chunk fecha ao fim de `SELAGEM_MS` = 5 s (ou ao encher, 64 KiB) e o `DURAVEL` demora até `ACK_TIMEOUT_MS` = 4 s: a janela é **≈ 9 s**. Se o líder (ou o seu disco) se perder dentro dela, os registos do chunk aberto ou ainda sem `DURAVEL` perdem-se; os anteriores são recuperáveis. Medido nos ensaios 11(e): 49 registos perdidos em ~4,9 s de escrita (ver abaixo).

## Experiências

Todas com o líder e as réplicas em `127.0.0.1`.

**1. Registo e tokens.** Registaram-se com tokens diferentes as réplicas `r1` a `r5` (`REGISTO rN`, `AUTENTICADA rN`). A reutilização de token, o token expirado, a PROVA com outra chave, o `OLA` com chave diferente, as mensagens antes da PROVA e `SUB`/`PUB` em tópicos alheios foram verificados com o teste automático `PubSubHubTeste` (todos os casos recusados com `ERRO ...` e cliente desligado; réplica não gravada em `replicas.txt`). Não foram repetidos à mão com processos `ReplicaService` reais.

**2. Morte e regresso.** Ao parar a `r3`: `DESLIGADA r3`, `ESTADO r3 VIVA -> SUSPEITA`, `ESTADO r3 SUSPEITA -> MORTA`. Ao relançá-la sem token: `AUTENTICADA r3`, `INVENTARIO r3 1 chunks`, `ESTADO r3 MORTA -> VIVA`.

**3. Líder em baixo.** `eventos-r1.txt`: `DESLIGADO erro: ... Connection reset`, depois `RELIGAR 1000`, `2000`, `4000`, `8000`, `16000`, `30000`, `30000`, ... (cada tentativa com `ERRO ligação: ... ConnectException`) até `LIGADO` quando o líder voltou. Após o reinício, as réplicas reenviaram `INVENTARIO` (`r1` e `r2` com 4 chunks, `r3` com 3) e voltaram a `VIVA` sem token.

**4. Escrita com 3 réplicas.** `/rajada n:50`: um chunk (LSN 1–50, `a7b8039f...42ab`, 24 592 bytes), `STORE` a `r1`, `r2`, `r3`, `DURAVEL` ao 2.º `ACK`. `catalogo.txt`: `a7b8039f...;1;50;24592;r1,r2,r3;DURAVEL`. `Get-FileHash` dos três `.bin` deu o mesmo valor, igual ao nome do ficheiro. `/estado`: `DURAVEL=1`, `subreplicados=0`, cada réplica com 24 592 bytes e 1 chunk.

**5. Distribuição por quota** (4 réplicas de 8, 2, 4 e 6 MB, 10 000 chunkId, primeira escolha, sem reservas):

| α | r1 (8 MB) | r2 (2 MB) | r3 (4 MB) | r4 (6 MB) |
|---|---|---|---|---|
| 0 | 24,9 % | 24,7 % | 25,0 % | 25,5 % |
| 1 | 39,7 % | 10,0 % | 19,9 % | 30,5 % |
| 2 | 53,3 % | 3,4 % | 13,3 % | 30,1 % |

Com α = 1 obtém-se `livre / soma(livres)` = 40/10/20/30 %, como esperado.

**6. Poucas réplicas vivas.** Com `r1` e `r2` vivas (`r3` e `r4` MORTA, `r5` sem espaço), o chunk `82a7caea...` (LSN 151–200) teve 2 `ACK`, ficou `DURAVEL` e `SUBREPLICADO ... 2/3`; as rondas 2 e 3 não encontraram candidatas e terminou com `DESISTIU ... 2/3`. O `/estado` mostrou `DURAVEL=4, subreplicados=1`. *O caso de 1 réplica viva (`SELADO` com 1/3) não foi executado; pelo código, 1 `ACK` não chega a `max(W_MIN, ⌊R/2⌋+1) = 2`, por isso o chunk ficaria `SELADO`.*

**7. Quota pequena.** A `r5` (quota 50 000 bytes) esteve `VIVA` e nunca recebeu um `STORE`, porque `50 000 < 24 592 + 65 536` (filtro de `Placement`); ficou com 0 chunks. *O evento `QUOTA` (STORE que não cabe) não foi provocado: o líder nunca envia um chunk que não cabe, pelo que só aparece se a réplica tiver um limite real inferior ao anunciado.*

**8. Hash errado.** Com 4 réplicas e a `r3` a responder com hash errado, o chunk `3452b3fa...` recebeu `STORE` em `r3`, `r4` e `r2`; `ACK-REJEITADO ... r3 hash diferente do chunkId`; ficou `DURAVEL` com `r4` e `r2`; `RONDA ... 2` enviou `STORE` a `r1` (a única por tentar) e chegou o `ACK`. Cópias finais no catálogo: `r4, r2, r1`.

**9. ACK com id alheio.** A `r3` com `-Dtpf.falha.idErrado=r2`: `ACK-REJEITADO 82a7caea... r3 id na mensagem (r2) difere do da ligação`.

## Questões de reflexão

**1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519? E se for intercetado?**
O Ed25519 prova que quem liga possui a chave privada de uma chave pública, mas não diz se essa chave *tem autorização para entrar*. Sem token, qualquer pessoa que alcançasse a porta registava uma chave sua com o id que quisesse. O token é a autorização de inscrição, entregue por um canal à parte pelo administrador. Se for intercetado nos 10 minutos, um atacante pode registar a sua própria réplica antes da legítima (o token é de uso único, por isso a legítima falha com `token inválido`, o que denuncia o roubo). O dano é limitado: a réplica só recebe chunks cifrados, e o administrador pode removê-la com `/replica-remover`. Daí a validade curta e o consumo só depois de uma PROVA válida.

**2. Porque é que se assina um prefixo e o id, e não apenas o nonce?**
O prefixo `tpf-registo|` separa domínios: a chave não pode ser levada a assinar um valor que seja válido noutro protocolo (a assinatura de um nonce "nu" podia servir para outra coisa). O id liga a assinatura à identidade reclamada, impedindo que uma prova seja reaproveitada para outro id. O nonce, novo e descartado após uma tentativa, impede a repetição de provas antigas.

**3. Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
Exemplo: a `r1` tem 200 000 bytes livres e dois chunks de 100 000 são selados ao mesmo tempo (threads A e B). A lê `livre = 200 000` e escolhe a `r1`; antes de A reservar, B também lê `200 000` e escolhe a `r1`. Ambos reservam: 200 000 reservados num espaço que só chega para um chunk (e sem sequer respeitar a margem). Quando os dois `STORE` chegam, a réplica recusa o segundo (`QUOTA`) e o líder perdeu uma ronda. Com `reserveAndChoose` atómica, B vê o livre já reduzido por A. O teste de concorrência (16 threads × 100 reservas) confirmou que nenhuma réplica ultrapassa o espaço livre.

**4. Porque é que a durabilidade exige W_MIN e a maioria de R? O que muda com R = 5? Que risco com W = 1? Que custo teria exigir R confirmações?**
A maioria garante que a maior parte das cópias existe (tolera a falha de uma minoria). O mínimo absoluto evita que um R pequeno dê garantias fracas: com R = 1 ou 2 a maioria é 1 ou 2, e com `W_MIN = 2` nunca se considera durável uma única cópia. Com R = 5 a maioria é 3, por isso são precisos 3 `ACK` (`max(2, 3)`); com R = 3 são 2. Com W = 1, um chunk é declarado durável com uma só cópia: se essa réplica falhar (ou mentir no `ACK`), perde-se o dado já "confirmado". Exigir R confirmações dá a garantia máxima, mas a latência passa a ser a da réplica mais lenta e basta uma réplica em baixo para o chunk nunca ficar durável (disponibilidade de escrita muito pior).

**5. Porque é que aqui uma maioria não serve para consistência?**
Os chunks são imutáveis e identificados pelo seu hash: não há duas versões do mesmo chunk nem escritores concorrentes, e qualquer cópia pode ser verificada comparando o SHA-256 com o `chunkId`. Há um único líder, que serializa as alterações ao catálogo (a única informação mutável) num só processo. Não é necessário que quóruns de leitura e escrita se intersectem, porque ler "a cópia errada" é impossível: ou o hash bate certo ou a cópia é descartada. A maioria serve só como limiar de durabilidade.

**6. Qual o efeito de α? Com α = 0, o espaço livre ainda influencia?**
α controla o peso do espaço livre: com α = 0 a escolha é uniforme (medido: ~25 % cada); com α = 1 a probabilidade é proporcional ao livre (40/10/20/30 %); com α = 2 favorece as réplicas grandes mais do que proporcionalmente (53/3/13/30 %). Com α = 0 o livre ainda conta como **filtro**: réplicas com `livre < tamanho + MARGEM_BYTES` ficam de fora, como a `r5` na experiência 7. Mas entre as que passam o filtro, o espaço deixa de pesar.

**7. Porque é que a réplica só envia ACK depois de gravar os ficheiros com ATOMIC_MOVE?**
O `ACK` é a promessa de que a cópia existe. Se fosse enviado antes, uma falha no meio deixava o líder convencido de uma cópia inexistente. Escrever num ficheiro temporário e fazer `ATOMIC_MOVE` garante que o nome final só existe com o conteúdo completo: nunca há um `.bin` meio escrito. Limitação reconhecida: a implementação não faz `fsync` antes do `move`, pelo que uma falha de energia no sistema operativo ainda podia perder o ficheiro; a atomicidade protege contra falhas do processo, não contra falhas da máquina.

**8. Porque é que o líder usa o id autenticado da ligação e não o `<id>` escrito no `ACK`?**
O `<id>` na mensagem é texto escolhido por quem a envia; o id da ligação foi provado com Ed25519. Se o líder confiasse no texto, uma réplica podia confirmar cópias em nome de outra e fazer chunks passarem a `DURAVEL` sem existirem. A experiência 9 mostra o `ACK` com `id na mensagem (r2)` a ser rejeitado.

## Limitações conhecidas

- Cópias que uma réplica gravou mas o líder não aceitou (como a `r3` nas experiências 8 e 9) eram órfãs na E2-03; desde a E2-04 o `INVENTARIO` + `DELETE` do reconciliador remove-as.
- Deteção de adulteração por posse é probabilística: 1 desafio por ronda, 8 por chunk, 1 KiB cada. No ensaio 11(f) um byte alterado em B não foi detetado em ~3 min; seria apanhado por `INTEGRIDADE` quando o chunk fosse lido (`/recuperar`) ou pelo ArquivoCheck.
- Com o espaço esgotado, após `MAX_RONDAS` o chunk fica com 2/3 cópias (`DESISTIU`).
- Parar o líder (Ctrl+C) não sela o chunk aberto: faz parte da janela de durabilidade.
- O efeito de α no ensaio 11(b) é amortecido por `MARGEM_BYTES` (64 KiB) e pelas quotas pequenas usadas.
- O estado em curso por chunk (`ReplicationManager.chunks`, tokens e reservas) está só em memória; se o líder reiniciar a meio de uma ronda, a ronda não é retomada. O catálogo e `replicas.txt` sobrevivem.
- A réplica considera-se registada ao enviar a PROVA e não quando o hub a aceita; se o 1.º registo falhar, é preciso apagar `dados-<id>/` e relançar com um token novo.
- `/config r` e `/recuperar` já não são provisórios na E2-04.

---

# E2-04 — Manutenção, manifesto e recuperação

## Reconciliador (`Reconciler`)

`ronda()` corre a cada `RECONCILIACAO_MS` (5 s) por esta ordem:

1. **`repararSubreplicados`**: conta as cópias confirmadas em réplicas **não MORTA** (VIVA e SUSPEITA contam). Se `< R`, regista `SUBREPLICADO`, ordena por menos cópias primeiro e repara no máximo `REPARACOES_POR_RONDA` = 20 chunks: destino por `reserveAndChoose` excluindo quem já tem o chunk; bytes de `selados/` ou, se faltarem, `FETCH` a uma réplica viva com verificação do hash antes de reenviar; `STORE` e o `ACK` válido segue o caminho da E2-03 e acrescenta a réplica ao catálogo; regista `REPARACAO;<chunkId>;<origem>;<destino>`.
2. **`removerExcesso`**: com `> R` cópias regista `EXCESSO` e envia `DELETE` às réplicas com menos espaço livre até restarem R (`REMOVIDO`).
3. **`desafiarPosse`**: um `POSSE?` por ronda, a uma réplica VIVA e um chunk ao acaso, com um desafio por usar. O líder pré-calcula `DESAFIOS_POR_CHUNK` = 8 desafios na selagem (intervalo aleatório de 1024 bytes + nonce, hash esperado). Resposta errada ou ausente em `ACK_TIMEOUT_MS` → `POSSE_FALHOU` e a cópia sai do catálogo (reparada na ronda seguinte).
4. **`publicarManifesto`**: quando a `geracao` do catálogo mudou ou passaram `MANIFESTO_MS`; só se houver uma réplica VIVA. Antes de incrementar a versão, garante que é superior à maior versão anunciada nos HB das réplicas.
5. **`onInventario`** (a cada `INVENTARIO`): acrescenta cópias de chunks conhecidos que o catálogo não tinha, `DELETE` de chunks desconhecidos, e `REGRESSO` se a réplica estava MORTA. Também deteta `COPIA_EM_FALTA` (catálogo diz que tem, o inventário não).

## Recuperação

- **Parcial** (`/recuperar <de> <ate>`): `chunksEntre` → `pedirChunk` (réplicas não MORTA ordenadas pelo tempo de resposta dos HB; `FETCH`; `DATA` em `ACK_TIMEOUT_MS`; `SHA-256(dados) == chunkId` **antes** de `ChunkCrypto.open`; se falhar, `INTEGRIDADE` e tenta a seguinte; sem resposta, tenta a seguinte sem `INTEGRIDADE`) → desserializa, filtra o intervalo, ordena por LSN. Não lê `selados/` nem `registos.log`. Se nenhuma cópia for válida: `ERRO` e lista dos LSN em falta.
- **Total** (`recuperarTudo`, no arranque se existe `master.key` e não existe `catalogo.txt`): aceita as réplicas de `replicas.txt` (espera até `ESPERA_REPLICAS_RECUPERACAO_MS` = 45 s por todas), publica `MANIFESTO?` em `tpf-ctl`, recolhe respostas, verifica o hash e tenta abrir cada uma com a `master.key`; **escolhe a versão mais alta que autentica** e ignora as outras (`MANIFESTO_IGNORADO`); reconstrói o catálogo (`deManifesto`), publica `INVENTARIO?` e aplica `onInventario` a cada resposta; obtém todos os chunks; reescreve `registos.log` (com cópia `registos.log.bak-<ms>` do anterior) e `catalogo.txt` de forma atómica; garante que a próxima versão de manifesto é superior à recuperada; regista `RECUPERADO;<de>;<ate>;<n>` e retoma a numeração no LSN seguinte. Se falhar (`ERRO;recuperarTudo;...`) não escreve nada, `apagarDesconhecidos` fica desligado e o líder **não publica manifestos** (para não apagar os bons).

## Comandos Discord
`/recuperar <de> <ate>` (registos ou anexo, réplicas usadas, falhas de integridade); `/config r <n>` (o reconciliador converge: repara ou remove); `/estado` (versão do manifesto, chunks com `< R`, `= R`, `> R` cópias, reparações em curso).

## ArquivoCheck
`java -cp target\classes tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]`. Só lê ficheiros. Relatório: 1 Durabilidade (LSN em falta: nunca selados / selados sem DURAVEL); 2 Replicação final (réplicas reais vs catálogo; `< R`, `= R`, `> R`); 3 Ocupação (bytes, quota, %, desvio-padrão); 4 Reparações (com `falhas.txt`: MORTA, 1.º `REPARACAO`, último ACK, nº de chunks); 5 Zero-knowledge (texto > 8 caracteres de `registos.log` nas pastas das réplicas); 6 Integridade (`INTEGRIDADE`, `POSSE_FALHOU` por réplica). Termina com código 1 se perdeu registos duráveis ou encontrou texto em claro.

---

# Ensaios E2-04

Máquina única, `127.0.0.1`; 4 réplicas A–D, R = 3, α = 1, salvo indicação. Falhas com `Stop-Process` (equivalente a `kill -9`). Nos tempos, "MORTA" = instante do `ESTADO … -> MORTA` menos o instante da falha em `falhas.txt`.

**11(a) — Figura 4.** 90 registos, falha de A, reparação, mais 5 registos; apagado o disco do líder (ficam só `master.key` e `replicas.txt`); A regressa com manifesto antigo. Resultado: `MORTA` 9,3 s após a falha; 1.ª `REPARACAO` 4,1 s depois; último ACK 13,4 s após a falha; recuperação total escolheu a v6 e ignorou a v3 (`MANIFESTO_IGNORADO`); `RECUPERADO;1;90;90`; `EXCESSO` (4/3) → `REMOVIDO` na réplica com menos espaço; LSN 91–95 perdidos (chunk aberto). Nota: duas primeiras tentativas falharam por defeitos nossos — o líder esperava só 10 s pelas réplicas (em *backoff* até 30 s) e publicou versões inferiores às das réplicas; corrigido com a espera de 45 s e o *bump* de versão (ver Reconciler e `recuperarTudo`).

**11(b) — Colocação** (`/rajada 400 50`, α = 0 / 1 / 2). Ver tabela na secção 13. Limitação: quota digitada com zeros a mais numa réplica na 1.ª tentativa; os valores da tabela usam as quotas reais; o efeito de α é amortecido por `MARGEM_BYTES`.

**11(c) — Falha de réplica.** Em vez de três falhas, matámos A, B, C e D à vez durante 1500 registos: 0 registos perdidos; deteção 9,2 / 10,0 / 9,5 / 8,8 s; 1.ª reparação após MORTA 4,7 / 2,1 / 0,6 / 3,2 s; chunks reparados 3 / 11 / 22 / 29; duração das reparações ≈ 0,015 / 0,073 / 5,0 / 5,05 s; 69 `REPARACAO` = 69 `EXCESSO` = 69 `REMOVIDO` (excesso removido no regresso); no fim 35 chunks com exatamente R.

**11(d) — Alteração de R.** **Não medido** como o enunciado pede (R 2→4→3 com réplica E de 10 MB e 200 registos). Validado em separado: `/config r 2 → 4 → 3` e `4 → 3` convergem (reparação para R maior, `EXCESSO`/`REMOVIDO` para R menor) sem intervenção. Não há medição do tempo de convergência nem da fração recebida por E.

**11(e) — Falha do líder** (apagamento total durante `/rajada`). 146 registos aceites, 97 recuperados (`RECUPERADO;1;97;97`), **49 perdidos**, todos no chunk aberto (≈ 4,9 s de escrita, dentro de `SELAGEM_MS`+`ACK_TIMEOUT_MS` ≈ 9 s).
**Variante** (manifesto antigo numa réplica): 217 aceites, 188 recuperados, 29 perdidos (chunk aberto); a v3 antiga foi ignorada em favor da v6.

**11(f) — Adulteração.** D (3 `.bin` apagados): `COPIA_EM_FALTA` ×3 pelo `INVENTARIO`, reparados. C (2 `.bin` trocados): `INTEGRIDADE` ×2 (o hash do ficheiro ≠ `chunkId`). B (1 byte alterado): **não detetado em ~3 min** (posse probabilística). Recuperação total depois: 0 registos perdidos, `RECUPERADO;1;300;300`.

**Falhas injetadas 1–6.** Ativadas por `-Dtpf.falha.*`. **Resultados: não registados no âmbito deste README** (tabela na secção 13 com o efeito esperado e o ArquivoCheck/log que o mostraria). Foram corridas algumas execuções de auditoria sem registo da falha ativa, pelo que não as atribuímos a nenhuma falha.

---

# 13. Tabelas de resultados

## 13.1 Métricas de desempenho

| Métrica | Valor |
|---|---|
| Deteção de falha (kill → MORTA) | 8,8 – 10,0 s (média ≈ 9,4 s; `MORTA_MS`=10 s; HB a cada 2 s) |
| 1.ª `REPARACAO` após MORTA | 0,6 – 4,7 s (ronda de 5 s) |
| Último ACK da reparação após a falha (11(a)) | 13,4 s |
| Chunks reparados por falha (11(c)) | 3 / 11 / 22 / 29 (A/B/C/D) |
| Duração da reparação (11(c)) | 0,015 s a 5 s |
| Reparações = excessos = removidos (11(c)) | 69 / 69 / 69 |
| Recuperação total (11(a), 11(e), 11(f)) | `RECUPERADO;1;90;90`, `1;97;97`, `1;300;300` (tempo total **não medido**) |
| Janela de durabilidade (teórica) | ≈ 9 s (`SELAGEM_MS`+`ACK_TIMEOUT_MS`) |
| Janela medida (11(e)) | 49 registos (~4,9 s) e 29 registos (variante) |
| Ocupação / desvio-padrão por α (11(b)) | ver tabela 13.3 |

## 13.2 Cenários de falha

| Cenário | Escritas aceites durante a falha | Menor nº de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática |
|---|---|---|---|---|---|
| 11(a) falha de A + apagar líder | 5 após a reparação (LSN 91–95) | 2 (R−1) | 5 (LSN 91–95, chunk aberto) | `HeartbeatMonitor`: MORTA 9,3 s; `Reconciler`: 1.ª reparação +4,1 s | Sim (reparação; recuperação total no arranque) |
| 11(c) A, B, C, D à vez | 1500 no total | 2 | 0 | MORTA 9,2 / 10,0 / 9,5 / 8,8 s | Sim; excesso removido no regresso |
| 11(e) falha do líder | 146 | — (catálogo reconstruído) | 49 (chunk aberto) | `recuperarTudo` no arranque (sem `catalogo.txt`) | Sim |
| 11(e) variante (manifesto antigo) | 217 | — | 29 (chunk aberto) | v3 ignorada por `recuperarTudo` | Sim |
| 11(f)-D (3 `.bin` apagados) | — | 2 | 0 | `INVENTARIO` → `COPIA_EM_FALTA` ×3 | Sim |
| 11(f)-C (2 `.bin` trocados) | — | 2 | 0 | `INTEGRIDADE` ×2 | Sim (contorna e repara) |
| 11(f)-B (1 byte alterado) | — | 3 (cópia má contada) | 0 | **não detetado** em ~3 min | Não (só quando lido) |
| 11(d) alteração de R | **não medido** | | | | |
| Falhas 1–6 | **não registado** | | | | |

## 13.3 Colocação por α (11(b))

`/rajada` repetida até haver `SUBREPLICADO`, R = 3, quotas: A 150 000, B 300 000, C 6 000 000, D 1 200 000 bytes. Ocupação final lida do ArquivoCheck (secção 3).

| α | Registos | Chunks | A (chunks · ocupação) | B | C | D | Desvio-padrão | Chunks `< R` / `= R` |
|---|---|---|---|---|---|---|---|---|
| 0 | 1600 | 15 | 2 · 54,63 % | 6 · 73,76 % | 15 · 12,36 % | 15 · 61,80 % | 23,13 p.p. | 7 / 8 |
| 1 | 1200 | 9 | 1 · 43,70 % | 4 · 72,38 % | 9 · 9,35 % | 9 · 46,77 % | 22,42 p.p. | 4 / 5 |
| 2 | 1200 | 10 | 2 · 51,90 % | 4 · 69,65 % | 10 · 9,42 % | 10 · 47,12 % | 21,94 p.p. | 4 / 6 |

(Saídas completas em `resultados/auditorias-11b.txt`; o log do líder com α = 2 mostra `SUBREPLICADO … 2/3` e `DESISTIU` nos chunks LSN 511–954 e 955–1102.)

**Leitura.** Com 4 réplicas e R = 3, cada chunk fica em 3 das 4, por isso C e D (as de maior espaço livre) têm quase todos os chunks em qualquer α. A (150 kB) e B (300 kB) enchem depressa: quando `livre < tamanho + MARGEM_BYTES` (64 KiB) deixam de ser candidatas e os chunks seguintes só têm C e D → 2/3 cópias → `SUBREPLICADO` e `DESISTIU` após `MAX_RONDAS` (daí os chunks `< R` no fim). O desvio-padrão desce ligeiramente com α (23,1 → 22,4 → 21,9 p.p.) mas a diferença é pequena e o efeito de α fica amortecido por `MARGEM_BYTES` e pela grande heterogeneidade das quotas (a percentagem de ocupação depende sobretudo da quota, não do α). Não é uma demonstração limpa de α; a demonstração de α está na distribuição estatística da E2-03 (experiência 5: 25/25/25/25 % com α = 0; 40/10/20/30 % com α = 1).

## 13.4 Falhas injetadas

| # | Propriedade | Efeito esperado (por construção) | Onde se vê |
|---|---|---|---|
| 1 | `tpf.falha.semReserva` (líder) | duas escritas escolhem a mesma réplica "quase cheia": quotas sobrepostas | ArquivoCheck, secção 3 (ocupação > 100 %) |
| 2 | `tpf.falha.chunkIdClaro` (líder) | `chunkId` já não é o hash do `.bin`: a réplica/validação do ACK falha | `ACK-REJEITADO`, `INTEGRIDADE` |
| 3 | `tpf.falha.ackAntes` (réplica) | ACK antes de gravar + kill: líder julga o chunk `DURAVEL` sem cópia | ArquivoCheck, secção 2 ("chunks duráveis sem cópia") |
| 4 | `tpf.falha.soVivas` (líder) | SUSPEITA (kill -STOP 10 s) deixa de contar → reparações desnecessárias e depois `EXCESSO` | contagem de `REPARACAO`/`REMOVIDO` |
| 5 | `tpf.falha.primeiroManifesto` (líder) | `recuperarTudo` aceita o primeiro manifesto (pode ser o antigo) → catálogo desatualizado | `MANIFESTO_ESCOLHIDO`, registos em falta |
| 6 | `tpf.falha.nonceZero` (líder) | nonce repetido: com GCM quebra a confidencialidade/autenticidade | revisão dos `.hdr` (nonce igual) |

## 13.5 Execução final do ArquivoCheck
`java -cp tpf-lider\target\classes tpf.ArquivoCheck tpf-lider\dados replicas\dados-A replicas\dados-B replicas\dados-C replicas\dados-D` (execução α = 1: 1200 registos aceites, 1200 presentes, 1200 duráveis com cópia recuperável): **registos duráveis perdidos: 0 · ocorrências de texto em claro: 0 · RESULTADO: OK**. Nonces repetidos entre chunks: 0 (23 `.hdr`).

---

# Questões de reflexão — E2-04

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**
As réplicas só têm blobs cifrados nomeados por hash: não sabem a que intervalo de LSN pertencem, quais fazem parte do arquivo, em que ordem, nem quantas cópias deviam existir. O catálogo (guardado também como manifesto) é o único mapa LSN → chunk → réplicas. Só com chunks, e mesmo tendo a `master.key`, o líder teria de abrir todos os blobs às cegas, não distinguiria chunks válidos de órfãos (apagados, de rondas falhadas) nem saberia que um chunk desapareceu de todas as réplicas, e perdia o estado (`DURAVEL`/`SELADO`, R). O manifesto dá o conjunto autoritativo; o inventário só complementa o que mudou depois.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é ignorado e o que garante que uma réplica não forja um manifesto?**
Na Figura 4 (parte 3), A esteve morta e regressa a t = 62 s com `manifesto.bin` v1, mas ainda com c1 (e c2, c3) no disco. Enquanto esteve em baixo, o reconciliador reparou c1 para outra réplica, por isso o catálogo v2 já lista c1 em 3 réplicas. O `INVENTARIO` de A diz que também tem c1: `onInventario` acrescenta essa cópia ao catálogo (o chunk é conhecido) e c1 fica com **4 cópias > R**; o reconciliador regista `EXCESSO`, envia `DELETE` à réplica com menos espaço livre (B, na figura) e, como o catálogo mudou, publica o manifesto v3. O v1 de A é ignorado porque a recuperação escolhe a **versão mais alta que autentica** (v2, nas outras três); A fica com v1 até receber v3 (o `HB` de A anuncia `versaoManifesto = 1`, por isso o líder sabe que está desatualizada). Uma réplica não consegue forjar um manifesto porque não tem a `master.key`: o GCM autentica o conteúdo e a `aad` (`tpf-v1` + versão de chave + salt + nonce) e uma adulteração falha a tag; o hash também tem de coincidir com o `chunkId`. O máximo que pode fazer é devolver um manifesto antigo **autêntico**, como A com v1, e a regra da versão mais alta neutraliza isso.

**3. Que informação dá o manifesto v3 a uma réplica que o guarda?**
Apenas texto cifrado (AES-256-GCM, chave derivada da `master.key` que a réplica não tem), o seu hash, a versão (em claro, inteiro), e o tamanho (aproximado, por causa do padding a `PAD_BYTES`). Não revela chunks, LSN, nem quem guarda o quê; só que existe um manifesto e, pelo tamanho/versão, uma noção grosseira do tamanho do catálogo e do ritmo de alterações. Coerente com o zero-knowledge: a réplica trata o manifesto como mais um blob.

**4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o claro? Relacionar com a Falha 2.**
Sobre o cifrado, qualquer um (réplica, auditor) verifica a integridade do blob sem chave: `SHA-256(.bin) == chunkId`. Sobre o claro, a réplica não consegue verificar nada, e o hash do claro vazaria informação (permite confirmar "este chunk contém X" e deduplicação entre utilizadores). Com a Falha 2 (`chunkIdClaro`) o `chunkId` deixa de coincidir com o hash do `.bin` que a réplica guarda e devolve; o ACK (hash do ficheiro) é rejeitado, e as verificações de hash antes de decifrar passam a falhar. *(Efeito não registado em execução.)*

**5. Mostrar no código: aad, verificação do hash antes de decifrar, escolha da versão mais alta.**
- `ChunkCrypto.construirAad`: `"tpf-v1"` + versão da chave (4 bytes) + `salt` + `nonce`; passado a `cipher.updateAAD(...)` em `seal` e `open`.
- `ChunkCrypto.open`: calcula `SHA-256(ciphertext)` e compara com o `chunkId` **antes** de verificar versão de chave, tamanhos e GCM.
- `Recovery.recuperarTudo`: ciclo sobre as respostas de `MANIFESTO?`: verifica hash, tenta abrir, regista `MANIFESTO_RECEBIDO`/`MANIFESTO_IGNORADO`, guarda a de maior `melhorVersao` e regista `MANIFESTO_ESCOLHIDO`.

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante um ACK? Como foi evitada?**
Poderia ver 2/3 cópias enquanto o 3.º `ACK` está a ser aplicado e lançar uma reparação em duplicado (→ 4/3 e `EXCESSO`), ou serializar um manifesto com a entrada a meio. Evitado por: métodos do `Catalog` `synchronized` e entradas imutáveis; `snapshotManifesto()` lê `geracao` e bytes sob o mesmo lock; o reconciliador salta chunks com `ReplicationManager.emCurso(chunkId)`; ordem de locks fixa `ReplicationManager → ReplicaRegistry/Catalog`.

**7. Porque é que as cópias de réplicas SUSPEITA continuam a contar? Comparar com a Falha 4.**
Uma réplica SUSPEITA (6–10 s sem HB) muitas vezes só reinicia ou perde a rede um instante; reparar logo copiaria chunks para nada e, no regresso, criaria excesso a apagar (custo de rede e disco). Só MORTA (10 s) justifica reparar. Com a Falha 4 (`soVivas`) uma réplica suspensa 10 s com `kill -STOP` faria o reconciliador reparar todos os seus chunks e depois removê-los (`EXCESSO`/`REMOVIDO`). *(Contagens da Falha 4 não registadas.)*

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de ACK? Relação com a janela de durabilidade.**
49 (146 aceites, 97 recuperados) na execução principal e 29 (217/188) na variante. Coincidem com os registos do chunk aberto (≈ 4,9 s de escrita desde a última selagem): ainda sem selagem/ACK no momento do apagamento. Estão dentro da janela `SELAGEM_MS`+`ACK_TIMEOUT_MS` ≈ 9 s; nenhum registo já `DURAVEL` se perdeu.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
Pré-calculados na selagem, quando o líder tem os bytes: depois pode já não os ter (disco perdido, `selados/` limpo), e calcular o esperado a pedir os bytes a uma réplica seria confiar na que se quer testar. Cada desafio (intervalo + nonce) só pode ser usado uma vez, senão a réplica podia guardar só o hash da resposta e apagar os dados; com intervalos e nonces novos tem de ter os bytes. O número finito (8 por chunk) limita as verificações.

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por candidatos que partilhem a master key?**
Passa a haver o risco de dois líderes ativos (partição ou eleição mal sucedida): ambos atribuem LSN, alteram o catálogo e publicam manifestos com a mesma versão e conteúdos diferentes — as réplicas guardam "a versão mais alta" e perdem a outra; o `recuperarTudo` poderia escolher um manifesto incompleto. É preciso consenso (eleição, *epochs*/*fencing*) para ter um único escritor e uma ordem total de versões e LSN; a `master.key` partilhada alarga também a superfície de ataque.
