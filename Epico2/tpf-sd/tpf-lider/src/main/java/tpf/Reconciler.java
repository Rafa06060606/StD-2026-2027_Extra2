package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Reconciliador periódico do líder (Sprint E2-04).
 * Executa numa thread própria a cada RECONCILIACAO_MS, por esta ordem:
 * 1) repararSubreplicados, 2) removerExcesso, 3) desafiarPosse, 4) publicarManifesto.
 *
 * Regras que mantêm tudo coerente:
 *  - Uma réplica conta como "ativa" se não está MORTA (VIVA e SUSPEITA contam).
 *  - Reparação: o STORE sai pelo ReplicationManager e a cópia só entra no catálogo com ACK válido.
 *  - Excesso: conta-se só as cópias em réplicas ativas (senão apagava-se uma cópia boa enquanto
 *    a réplica MORTA continua listada).
 *  - Posse: só se desafiam réplicas VIVA (uma réplica parada responderia "nada" e daria falso alarme).
 *  - Manifesto: publica-se quando a geração do catálogo mudou ou passou MANIFESTO_MS.
 */
public final class Reconciler {

    public record DesafioPosse(String chunkId, long inicio, int comprimento,
                               byte[] nonce, String esperadoHex, boolean usado) {
        String paraLinha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";"
                    + Base64.getEncoder().encodeToString(nonce) + ";"
                    + esperadoHex + ";" + usado;
        }

        static DesafioPosse deLinha(String linha) {
            String[] p = linha.split(";", -1);
            if (p.length != 6) throw new IllegalArgumentException("Linha inválida em desafios.txt: " + linha);
            return new DesafioPosse(
                    p[0],
                    Long.parseLong(p[1]),
                    Integer.parseInt(p[2]),
                    Base64.getDecoder().decode(p[3]),
                    p[4],
                    Boolean.parseBoolean(p[5])
            );
        }

        DesafioPosse marcarUsado() {
            return new DesafioPosse(chunkId, inicio, comprimento, nonce, esperadoHex, true);
        }
    }

    private final Path pastaDados;
    private final Path selados;
    private final Path ficheiroDesafios;
    private final byte[] masterKey;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final PedidoHub pedidos;
    private final ReplicationManager replicacao;
    private final Consumer<String> eventos;

    private final ScheduledExecutorService executor;
    private final SecureRandom rng = new SecureRandom();
    private final Object lockDesafios = new Object();
    private final Object lockManifesto = new Object();

    private final List<DesafioPosse> desafios = new ArrayList<>();
    /** Chunks para os quais já se registou SUBREPLICADO (evita repetir o evento a cada ronda). */
    private final Set<String> subreplicadosAnunciados = new HashSet<>();
    /** true = publicar já (usado por /config r); a deteção normal é pela geração do catálogo. */
    private final AtomicBoolean forcarManifesto = new AtomicBoolean(false);

    private volatile PubSubHub hub;
    private volatile long ultimaPublicacaoManifestoMs = 0L;
    private volatile long geracaoPublicada = -1L;
    /** Falso se a recuperação total não achou manifesto: então NÃO se apagam chunks "desconhecidos". */
    private volatile boolean apagarDesconhecidos = true;
    private ScheduledFuture<?> tarefaRonda;

    public Reconciler(Path pastaDados, byte[] masterKey, Catalog catalogo,
                      ReplicaRegistry registry, PedidoHub pedidos, ReplicationManager replicacao,
                      Consumer<String> eventos) throws IOException {
        this.pastaDados = pastaDados;
        this.selados = pastaDados.resolve("selados");
        this.ficheiroDesafios = pastaDados.resolve("desafios.txt");
        this.masterKey = masterKey.clone();
        this.catalogo = catalogo;
        this.registry = registry;
        this.pedidos = pedidos;
        this.replicacao = replicacao;
        this.eventos = eventos;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reconciler");
            t.setDaemon(true);
            return t;
        });
        carregarDesafios();
    }

    public void setHub(PubSubHub hub) { this.hub = hub; }

    public void setApagarDesconhecidos(boolean v) { this.apagarDesconhecidos = v; }

    private volatile boolean manifestosBloqueados = false;
    /** Depois de uma recuperação total falhada: não publicar manifestos (o catálogo local está vazio e apagaria os bons). */
    public void bloquearManifestos() { this.manifestosBloqueados = true; }

    /** Força a publicação de um manifesto na próxima ronda (ex.: depois de /config r). */
    public void marcarCatalogoAlterado() { forcarManifesto.set(true); }

    public int reparacoesEmCursoCount() { return replicacao.reparacoesEmCurso(); }

    public void iniciar() {
        if (tarefaRonda != null) return;
        tarefaRonda = executor.scheduleAtFixedRate(
                this::rondaSegura, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public void parar() {
        if (tarefaRonda != null) tarefaRonda.cancel(false);
        executor.shutdownNow();
    }

    private void rondaSegura() {
        try {
            ronda();
        } catch (Throwable t) {
            eventos.accept("ERRO reconciler: " + t);
        }
    }

    /** Executa uma ronda completa pela ordem exigida no enunciado. */
    public void ronda() throws Exception {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifestoSeNecessario();
    }

    // ================= auxiliares de estado =================

    private Map<String, EstadoReplica> mapaEstados() {
        Map<String, EstadoReplica> m = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) m.put(v.id(), v.estado());
        return m;
    }

    /**
     * Réplica "ativa" = conta como cópia. VIVA e SUSPEITA contam; MORTA não.
     * Réplica que o registo ainda não conhece (ex.: o líder acabou de arrancar e ainda não
     * chegou o HB): conta se estiver registada no hub; uma réplica revogada não conta.
     */
    private boolean ativa(String replica, Map<String, EstadoReplica> estados) {
        EstadoReplica st = estados.get(replica);
        if (Wire.FALHA_SO_VIVAS) return st == EstadoReplica.VIVA;   // FALHA 4: SUSPEITA deixa de contar
        if (st != null) return st != EstadoReplica.MORTA;
        PubSubHub h = this.hub;
        return h != null && h.estaRegistada(replica);
    }

    // ================= 1. repararSubreplicados =================

    public void repararSubreplicados() {
        int r = Wire.r();
        Map<String, EstadoReplica> estados = mapaEstados();

        record Candidato(EntradaCatalogo entrada, int ativas) { }
        PriorityQueue<Candidato> fila = new PriorityQueue<>(Comparator.comparingInt(Candidato::ativas));

        Set<String> subreplicadosAgora = new HashSet<>();
        for (EntradaCatalogo e : catalogo.todasEntradas()) {
            if (replicacao.emCurso(e.chunkId())) continue;       // escrita/reparação a meio: não mexer
            int ativas = 0;
            for (String rep : e.replicas()) if (ativa(rep, estados)) ativas++;
            if (ativas < r) {
                subreplicadosAgora.add(e.chunkId());
                if (subreplicadosAnunciados.add(e.chunkId())) {
                    eventos.accept("SUBREPLICADO " + e.chunkId() + " " + ativas + "/" + r);
                }
                fila.add(new Candidato(e, ativas));
            }
        }
        subreplicadosAnunciados.retainAll(subreplicadosAgora);

        int reparados = 0;
        while (!fila.isEmpty() && reparados < Wire.REPARACOES_POR_RONDA) {
            Candidato c = fila.poll();
            if (repararUmChunk(c.entrada(), r - c.ativas(), estados)) reparados++;
        }
    }

    private boolean repararUmChunk(EntradaCatalogo entrada, int faltam, Map<String, EstadoReplica> estados) {
        String chunkId = entrada.chunkId();
        try {
            OrigemBytes origem = obterBytesChunk(chunkId, entrada, estados);
            if (origem == null) {
                eventos.accept("ERRO reparacao " + chunkId + ": sem bytes (nem em selados/ nem numa réplica)");
                return false;
            }
            // Destinos: nunca uma réplica que o catálogo já lista (nem as MORTA).
            List<String> destinos = replicacao.reparar(chunkId, entrada.tamanho(), faltam,
                    new HashSet<>(entrada.replicas()), origem.origem(), origem.hdrBytes(), origem.binBytes());
            return !destinos.isEmpty();
        } catch (Exception e) {
            eventos.accept("ERRO reparacao " + chunkId + ": " + e);
            return false;
        }
    }

    private record OrigemBytes(String origem, byte[] hdrBytes, byte[] binBytes) { }

    /** Bytes de selados/ se existirem e o hash bater; senão FETCH a uma réplica ativa (hash verificado). */
    private OrigemBytes obterBytesChunk(String chunkId, EntradaCatalogo entrada,
                                        Map<String, EstadoReplica> estados) throws Exception {
        Path binPath = selados.resolve(chunkId + ".bin");
        Path hdrPath = selados.resolve(chunkId + ".hdr");
        if (Files.exists(binPath) && Files.exists(hdrPath)) {
            byte[] bin = Files.readAllBytes(binPath);
            byte[] hdr = Files.readAllBytes(hdrPath);
            if (Wire.sha256Hex(bin).equals(chunkId)) return new OrigemBytes("selados", hdr, bin);
        }

        PubSubHub currentHub = this.hub;
        if (currentHub == null) return null;

        for (String rep : entrada.replicas()) {
            if (!ativa(rep, estados)) continue;
            String pedidoId = pedidos.novoId();
            CompletableFuture<PedidoHub.Resposta<Wire.Data>> fut =
                    pedidos.aguardarUnico(pedidoId, Wire.ACK_TIMEOUT_MS);
            if (currentHub.publish("tpf-r-" + rep, new Wire.Fetch(pedidoId, chunkId).encode()) <= 0) continue;
            try {
                PedidoHub.Resposta<Wire.Data> resp = fut.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                Wire.Data data = resp.valor();
                // Hash verificado ANTES de reenviar os bytes a outra réplica.
                if (!Wire.sha256Hex(data.dados()).equals(chunkId)) {
                    eventos.accept("INTEGRIDADE;" + chunkId + ";" + rep);
                    descartarCopia(chunkId, rep);
                    continue;
                }
                String hdrLinha = data.versaoChave() + ";"
                        + Base64.getEncoder().encodeToString(data.salt()) + ";"
                        + Base64.getEncoder().encodeToString(data.nonce()) + System.lineSeparator();
                return new OrigemBytes(rep, hdrLinha.getBytes(StandardCharsets.UTF_8), data.dados());
            } catch (TimeoutException | CancellationException | ExecutionException ignored) {
                // sem resposta: tenta a seguinte
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    // ================= 2. removerExcesso =================

    public void removerExcesso() {
        int r = Wire.r();
        PubSubHub currentHub = this.hub;
        if (currentHub == null) return;
        Map<String, EstadoReplica> estados = mapaEstados();
        Map<String, Long> livrePorReplica = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) livrePorReplica.put(v.id(), v.livre());

        for (EntradaCatalogo e : catalogo.todasEntradas()) {
            if (replicacao.emCurso(e.chunkId())) continue;
            List<String> ativas = new ArrayList<>();
            for (String rep : e.replicas()) if (ativa(rep, estados)) ativas.add(rep);
            if (ativas.size() <= r) continue;

            eventos.accept("EXCESSO " + e.chunkId() + " " + ativas.size() + "/" + r);
            // Menos espaço livre primeiro (empate: id, para ser determinístico).
            ativas.sort(Comparator.<String>comparingLong(rep -> livrePorReplica.getOrDefault(rep, Long.MAX_VALUE))
                    .thenComparing(Comparator.naturalOrder()));

            int aRemover = ativas.size() - r;
            for (int i = 0; i < aRemover; i++) {
                String alvo = ativas.get(i);
                if (currentHub.publish("tpf-r-" + alvo, new Wire.Delete(e.chunkId()).encode()) <= 0) continue;
                try {
                    catalogo.removerReplica(e.chunkId(), alvo);
                } catch (IOException ex) {
                    eventos.accept("ERRO removerReplica " + e.chunkId() + ": " + ex);
                    continue;
                }
                eventos.accept("REMOVIDO " + e.chunkId() + " " + alvo);
            }
        }
    }

    // ================= 3. desafiarPosse =================

    /** Chamado na selagem: pré-calcula DESAFIOS_POR_CHUNK desafios sobre o texto cifrado. */
    public void gerarDesafiosParaChunk(String chunkId, byte[] ciphertext) throws IOException {
        if (ciphertext == null || ciphertext.length == 0) return;
        synchronized (lockDesafios) {
            for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
                int comp = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
                long inicio = (ciphertext.length == comp)
                        ? 0L
                        : (rng.nextLong() & Long.MAX_VALUE) % (ciphertext.length - comp + 1L);
                byte[] nonce = new byte[12];
                rng.nextBytes(nonce);

                byte[] fatia = Arrays.copyOfRange(ciphertext, (int) inicio, (int) inicio + comp);
                byte[] entrada = new byte[nonce.length + fatia.length];
                System.arraycopy(nonce, 0, entrada, 0, nonce.length);
                System.arraycopy(fatia, 0, entrada, nonce.length, fatia.length);
                desafios.add(new DesafioPosse(chunkId, inicio, comp, nonce, Wire.sha256Hex(entrada), false));
            }
            gravarDesafiosAtomico();
        }
    }

    public void desafiarPosse() {
        PubSubHub currentHub = this.hub;
        if (currentHub == null) return;

        // Escolher um desafio livre cujo chunk exista e tenha uma réplica VIVA para responder.
        Map<String, EstadoReplica> estados = mapaEstados();
        DesafioPosse escolhido = null;
        String replicaAlvo = null;
        synchronized (lockDesafios) {
            List<Integer> livres = new ArrayList<>();
            for (int i = 0; i < desafios.size(); i++) if (!desafios.get(i).usado()) livres.add(i);
            Collections.shuffle(livres, rng);
            for (int idx : livres) {
                DesafioPosse d = desafios.get(idx);
                Optional<EntradaCatalogo> oe = catalogo.obter(d.chunkId());
                if (oe.isEmpty()) continue;
                List<String> vivas = new ArrayList<>();
                for (String rep : oe.get().replicas()) if (estados.get(rep) == EstadoReplica.VIVA) vivas.add(rep);
                if (vivas.isEmpty()) continue;
                replicaAlvo = vivas.get(rng.nextInt(vivas.size()));
                escolhido = d;
                desafios.set(idx, d.marcarUsado());            // cada desafio usa-se uma só vez
                try {
                    gravarDesafiosAtomico();
                } catch (IOException e) {
                    eventos.accept("ERRO gravar desafios.txt: " + e);
                }
                break;
            }
        }
        if (escolhido == null) return;

        String pedidoId = pedidos.novoId();
        CompletableFuture<PedidoHub.Resposta<Wire.Posse>> fut =
                pedidos.aguardarUnico(pedidoId, Wire.ACK_TIMEOUT_MS);
        int enviados = currentHub.publish("tpf-r-" + replicaAlvo,
                new Wire.PossePedido(pedidoId, escolhido.chunkId(), escolhido.inicio(),
                        escolhido.comprimento(), escolhido.nonce()).encode());
        if (enviados <= 0) return;                             // não chegou: não é falha de posse

        try {
            PedidoHub.Resposta<Wire.Posse> resp = fut.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (!escolhido.esperadoHex().equalsIgnoreCase(resp.valor().hash())) {
                falhaPosse(escolhido.chunkId(), replicaAlvo);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {                                // timeout ou cancelado = sem resposta
            falhaPosse(escolhido.chunkId(), replicaAlvo);
        }
    }

    private void falhaPosse(String chunkId, String replica) {
        eventos.accept("POSSE_FALHOU;" + chunkId + ";" + replica);
        descartarCopia(chunkId, replica);                     // a reparação acontece na ronda seguinte
    }

    /**
     * Tira a cópia do catálogo E manda a réplica apagá-la. Sem o DELETE, se a reparação voltasse a
     * escolher a mesma réplica, ela responderia "já existia" e o ficheiro corrompido ficava lá.
     */
    private void descartarCopia(String chunkId, String replica) {
        try {
            catalogo.removerReplica(chunkId, replica);
        } catch (IOException e) {
            eventos.accept("ERRO removerReplica " + chunkId + ": " + e);
        }
        PubSubHub h = this.hub;
        if (h != null) h.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
    }

    private void carregarDesafios() throws IOException {
        if (!Files.exists(ficheiroDesafios)) return;
        synchronized (lockDesafios) {
            desafios.clear();
            for (String linha : Files.readAllLines(ficheiroDesafios, StandardCharsets.UTF_8)) {
                if (!linha.isBlank()) desafios.add(DesafioPosse.deLinha(linha));
            }
        }
    }

    /** Chamar com lockDesafios tomado. */
    private void gravarDesafiosAtomico() throws IOException {
        Files.createDirectories(pastaDados);
        StringBuilder sb = new StringBuilder();
        for (DesafioPosse d : desafios) sb.append(d.paraLinha()).append('\n');
        Path tmp = ficheiroDesafios.resolveSibling(ficheiroDesafios.getFileName() + ".tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        Files.move(tmp, ficheiroDesafios, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    // ================= 4. publicarManifesto =================

    public void publicarManifestoSeNecessario() {
        long agora = System.currentTimeMillis();
        boolean porTempo = (agora - ultimaPublicacaoManifestoMs) >= Wire.MANIFESTO_MS;
        boolean porAlteracao = catalogo.geracao() != geracaoPublicada || forcarManifesto.get();
        if (!porTempo && !porAlteracao) return;
        try {
            publicarManifestoAgora();
        } catch (Exception e) {
            eventos.accept("ERRO publicarManifesto: " + e);
        }
    }

    public void publicarManifestoAgora() throws Exception {
        PubSubHub currentHub = this.hub;
        if (currentHub == null) return;
        synchronized (lockManifesto) {
            if (manifestosBloqueados) return;
            List<String> vivas = new ArrayList<>();
            for (ReplicaRegistry.Vista v : registry.snapshot()) {
                if (v.estado() == EstadoReplica.VIVA) vivas.add(v.id());
            }
            if (vivas.isEmpty()) return;                       // ninguém a quem enviar: não gastar uma versão

            Catalog.SnapshotManifesto snap = catalogo.snapshotManifesto();
            byte[] padded = Sealed.prepararConteudo(snap.dados());
            ChunkCrypto.Resultado cifrado = ChunkCrypto.seal(padded, masterKey);
            // Nunca publicar uma versão que as réplicas já ultrapassaram (senão ignoram-na em silêncio):
            // sobe-se a versão local até à maior que qualquer réplica diz guardar (campo do HB).
            long maiorNasReplicas = 0;
            for (ReplicaRegistry.Vista v : registry.snapshot()) maiorNasReplicas = Math.max(maiorNasReplicas, v.versaoManifesto());
            catalogo.garantirVersaoSuperiorA(maiorNasReplicas);
            long versao = catalogo.proximoManifesto();

            String msg = new Wire.Manifesto(versao, cifrado.chunkId(), cifrado.keyVersion(),
                    cifrado.salt(), cifrado.nonce(), cifrado.ciphertext()).encode();
            for (String id : vivas) currentHub.publish("tpf-r-" + id, msg);

            ultimaPublicacaoManifestoMs = System.currentTimeMillis();
            geracaoPublicada = snap.geracao();
            forcarManifesto.set(false);
            eventos.accept("MANIFESTO;" + versao);
        }
    }

    // ================= 5. onInventario =================

    /**
     * Chamado em cada INVENTARIO (espontâneo ao ligar, ou resposta a INVENTARIO?):
     *  - REGRESSO se a réplica estava MORTA;
     *  - acrescenta ao catálogo as cópias de chunks conhecidos que ainda não estavam registadas;
     *  - DELETE dos chunks que o catálogo não conhece (salvo se a recuperação total falhou);
     *  - retira do catálogo as cópias que o catálogo dava como existentes mas a réplica já não tem
     *    (a reparação trata delas na ronda seguinte).
     */
    public void onInventario(String replica, List<String> chunkIds) throws IOException {
        Optional<ReplicaRegistry.Vista> vista = registry.vista(replica);
        if (vista.isPresent() && vista.get().estado() == EstadoReplica.MORTA) {
            eventos.accept("REGRESSO " + replica);
        }

        Set<String> presentes = new HashSet<>(chunkIds);
        PubSubHub currentHub = this.hub;

        for (String cid : presentes) {
            if (catalogo.obter(cid).isEmpty() && apagarDesconhecidos && currentHub != null) {
                if (currentHub.publish("tpf-r-" + replica, new Wire.Delete(cid).encode()) > 0) {
                    eventos.accept("REMOVIDO " + cid + " " + replica);
                }
            }
        }

        for (EntradaCatalogo e : catalogo.todasEntradas()) {
            boolean tem = presentes.contains(e.chunkId());
            boolean listada = e.replicas().contains(replica);
            if (tem && !listada) {
                catalogo.adicionarReplica(e.chunkId(), replica);
            } else if (!tem && listada && !replicacao.emCurso(e.chunkId())) {
                if (catalogo.removerReplica(e.chunkId(), replica)) {
                    eventos.accept("COPIA_EM_FALTA;" + e.chunkId() + ";" + replica);
                }
            }
        }
    }
}