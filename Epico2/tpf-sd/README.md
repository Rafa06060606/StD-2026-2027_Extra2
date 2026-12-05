# Sprint E2-03 — Comunicação líder–réplicas, colocação e escrita replicada

**Requisito:** JDK 25 LTS para compilar e executar o líder e as réplicas.

O líder (`tpf-lider`) corre o `LeaderBot` (JDA) e um hub pub/sub sobre WebSocket (`PubSubHub`) no mesmo processo. As réplicas (`tpf-replica`) são processos independentes que se registam com um token de uso único, autenticam-se por desafio-resposta Ed25519, enviam heartbeats e guardam apenas bytes cifrados (`.bin` e `.hdr`). Nunca recebem a master key, o catálogo nem registos em claro.

## Estrutura

```
Epico2/tpf-sd/
  tpf-lider/    Wire, Placement, ReplicaRegistry, HeartbeatMonitor, Catalog, EntradaCatalogo,
                EstadoReplica, EstadoChunk, PubSubHub, ReplicationManager, RegistoManager, LeaderBot ...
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

**Parâmetros** (classe `Wire`, todos configuráveis com `-Dtpf.*`): `tpf.porto=8765`, `PERIODO_HB_MS=2000`, `SUSPEITA_MS=6000`, `MORTA_MS=10000`, `TOKEN_VALIDADE_MS=600000`, `R=3`, `W_MIN=2`, `ACK_TIMEOUT_MS=4000`, `MAX_RONDAS=3`, `MARGEM_BYTES=65536`, `ALFA=1.0`, `BACKOFF_MIN_MS/BACKOFF_MAX_MS=1000/30000`. A maioria e os ACK necessários são calculados: `⌊R/2⌋+1` e `max(W_MIN, ⌊R/2⌋+1)`.

**Falhas introduzidas de propósito** (só na réplica): `-Dtpf.falha.hashErrado=true` (ACK com hash errado) e `-Dtpf.falha.idErrado=<id>` (ACK com o id de outra réplica).

## Tópicos

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | só a réplica `<id>` | pedidos dirigidos (`STORE`) |
| `tpf-ctl` | líder | todas as réplicas | difusão (próximo sprint) |
| `tpf-lider` | réplicas | líder (em processo, sem rede) | `HB`, `INVENTARIO`, `ACK` |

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
| `HB` | réplica → líder | `HB;<id>;<usados>;<quota>` a cada `PERIODO_HB_MS` |
| `INVENTARIO` | réplica → líder | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` após cada ligação |
| `STORE` | líder → réplica | `STORE;<chunkId>;<hdrB64>;<binB64>` |
| `ACK` | réplica → líder | `ACK;<id>;<chunkId>;<sha256>` |

**Ficheiros.** `replicas.txt`: `id;chavePublicaB64`. `catalogo.txt`: `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` (réplicas separadas por vírgulas; estados `SELADO` e `DURAVEL`; *subreplicado* é derivado de `copias < R`, não é um estado). Ambos são reescritos com ficheiro temporário + `ATOMIC_MOVE`. O `chunkId` é o SHA-256 em hex do `.bin` (ciphertext + tag GCM); o salt e o nonce vão no `.hdr`.

**Eventos no líder:** `STORE <chunkId> -> <id>`, `ACK <chunkId> <id>`, `ACK-REJEITADO <chunkId> <id> <motivo>`, `DURAVEL <chunkId>`, `SUBREPLICADO <chunkId> <n>/<R>`, `RONDA <chunkId> <k>`, `ESTADO <id> <antigo> -> <novo>`. **Eventos na réplica** (`eventos-<id>.txt`): `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO`.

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

- Sem reconciliação (próximo sprint): cópias que uma réplica gravou mas o líder não aceitou (como a `r3` nas experiências 8 e 9) ficam órfãs, e chunks `SELADO` ou subreplicados não são reparados depois do fim das rondas.
- O estado em curso por chunk (`ReplicationManager.chunks`, tokens e reservas) está só em memória; se o líder reiniciar a meio de uma ronda, a ronda não é retomada. O catálogo e `replicas.txt` sobrevivem.
- A réplica considera-se registada ao enviar a PROVA e não quando o hub a aceita; se o 1.º registo falhar, é preciso apagar `dados-<id>/` e relançar com um token novo.
- `/config r` e `/recuperar` mantêm a resposta provisória do sprint anterior.