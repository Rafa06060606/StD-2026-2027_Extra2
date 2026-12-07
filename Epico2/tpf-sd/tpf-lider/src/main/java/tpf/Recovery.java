package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * Recuperação parcial (por intervalo de LSN a partir das réplicas) e recuperação total
 * (após perda do disco do líder, a partir de master.key e replicas.txt).
 */
public final class Recovery {

    public record ResultadoParcial(List<Registo> registos,
                                   Set<String> replicasUsadas,
                                   List<String> falhasIntegridade,
                                   List<String> intervalosEmFalta) { }

    public record ResultadoTotal(long lsnDe, long lsnAte, int totalRegistos) { }

    private final Path pastaDados;
    private final byte[] masterKey;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final PedidoHub pedidos;
    private final Consumer<String> eventos;
    private volatile PubSubHub hub;

    public Recovery(Path pastaDados, byte[] masterKey, Catalog catalogo,
                    ReplicaRegistry registry, PedidoHub pedidos, Consumer<String> eventos) {
        this.pastaDados = pastaDados;
        this.masterKey = masterKey.clone();
        this.catalogo = catalogo;
        this.registry = registry;
        this.pedidos = pedidos;
        this.eventos = eventos;
    }

    public void setHub(PubSubHub hub) {
        this.hub = hub;
    }

    // ================= 1. Recuperação parcial (/recuperar <de> <ate>) =================

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public ResultadoParcial recuperarDetalhado(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> entradas = catalogo.chunksEntre(lsnDe, lsnAte);
        Set<String> replicasUsadas = new LinkedHashSet<>();
        List<String> falhasIntegridade = new ArrayList<>();
        List<String> intervalosEmFalta = new ArrayList<>();
        Map<Long, Registo> porLsn = new TreeMap<>();

        for (EntradaCatalogo entrada : entradas) {
            ChunkRecuperado rec = pedirChunk(entrada.chunkId(), entrada.replicas(), replicasUsadas, falhasIntegridade);
            if (rec == null) {
                long faltaDe = Math.max(lsnDe, entrada.lsnDe());
                long faltaAte = Math.min(lsnAte, entrada.lsnAte());
                String detalhe = "chunk=" + entrada.chunkId() + " LSN " + faltaDe + ".." + faltaAte;
                intervalosEmFalta.add(detalhe);
                eventos.accept("ERRO;recuperar;" + detalhe);
                continue;
            }
            for (Registo reg : rec.registos()) {
                if (reg.lsn() >= lsnDe && reg.lsn() <= lsnAte) {
                    porLsn.put(reg.lsn(), reg);
                }
            }
        }

        return new ResultadoParcial(List.copyOf(porLsn.values()), replicasUsadas,
                falhasIntegridade, intervalosEmFalta);
    }

    private record ChunkRecuperado(String chunkId, String replicaFonte, List<Registo> registos) { }

    /**
     * Pede um chunk às réplicas não MORTA ordenadas pela rapidez dos últimos heartbeats.
     * Verifica sempre o hash SHA-256 ANTES de decifrar com ChunkCrypto.open.
     */
    public ChunkRecuperado pedirChunk(String chunkId, List<String> replicasCandidatas,
                                     Set<String> replicasUsadasOut,
                                     List<String> falhasIntegridadeOut) {
        PubSubHub currentHub = this.hub;
        if (currentHub == null) return null;

        Map<String, ReplicaRegistry.Vista> vistas = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            vistas.put(v.id(), v);
        }

        List<String> ordenadas = new ArrayList<>();
        for (String rep : replicasCandidatas) {
            ReplicaRegistry.Vista v = vistas.get(rep);
            if (v != null && v.estado() != EstadoReplica.MORTA) {
                ordenadas.add(rep);
            }
        }
        ordenadas.sort(Comparator.comparingLong(rep -> {
            ReplicaRegistry.Vista v = vistas.get(rep);
            return v != null ? v.intervaloHbMs() : Long.MAX_VALUE;
        }));

        for (String rep : ordenadas) {
            String pedidoId = pedidos.novoId();
            CompletableFuture<PedidoHub.Resposta<Wire.Data>> fut =
                    pedidos.aguardarUnico(pedidoId, Wire.ACK_TIMEOUT_MS);
            if (currentHub.publish("tpf-r-" + rep, new Wire.Fetch(pedidoId, chunkId).encode()) <= 0) {
                continue;
            }
            try {
                PedidoHub.Resposta<Wire.Data> resp = fut.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                Wire.Data data = resp.valor();

                // 1. Verificar hash SHA-256(dados) == chunkId ANTES de decifrar.
                String sha = Wire.sha256Hex(data.dados());
                if (!sha.equalsIgnoreCase(chunkId)) {
                    eventos.accept("INTEGRIDADE;" + chunkId + ";" + rep);
                    if (falhasIntegridadeOut != null) falhasIntegridadeOut.add(chunkId + " (" + rep + ": hash)");
                    descartarCopia(chunkId, rep);
                    continue;
                }

                // 2. Decifrar e autenticar com ChunkCrypto.open (versão de chave, aad, tag GCM).
                byte[] padded = ChunkCrypto.open(chunkId, data.dados(), data.salt(),
                        data.nonce(), data.versaoChave(), masterKey);
                byte[] serializado = removerPadding(padded);
                List<Registo> regs = Chunk.desserializar(serializado);

                if (replicasUsadasOut != null) replicasUsadasOut.add(rep);
                return new ChunkRecuperado(chunkId, rep, regs);
            } catch (TimeoutException | CancellationException semResposta) {
                // Sem resposta no timeout: tenta a réplica seguinte sem registar INTEGRIDADE.
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return null;
            } catch (Exception authOuFormatoFalhou) {
                eventos.accept("INTEGRIDADE;" + chunkId + ";" + rep);
                if (falhasIntegridadeOut != null) falhasIntegridadeOut.add(chunkId + " (" + rep + ": auth/formato)");
                descartarCopia(chunkId, rep);
            }
        }
        return null;
    }

    /** Cópia má: sai do catálogo e a réplica apaga-a; o Reconciler repõe-a depois. */
    private void descartarCopia(String chunkId, String replica) {
        try {
            catalogo.removerReplica(chunkId, replica);
        } catch (IOException e) {
            eventos.accept("ERRO removerReplica " + chunkId + ": " + e);
        }
        PubSubHub h = this.hub;
        if (h != null) h.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
    }

    private static byte[] removerPadding(byte[] padded) throws IOException { return removerPadding(padded, 4); }

    /** minimo = menor comprimento útil aceite (4 num chunk de registos; 0 num manifesto, que pode ser de um catálogo vazio). */
    private static byte[] removerPadding(byte[] padded, int minimo) throws IOException {
        if (padded.length < 4) throw new IOException("Chunk decifrado demasiado curto.");
        int tamanho = ByteBuffer.wrap(padded, 0, 4).getInt();
        if (tamanho < minimo || tamanho > padded.length - 4) {
            throw new IOException("Comprimento útil inválido no chunk decifrado.");
        }
        return Arrays.copyOfRange(padded, 4, 4 + tamanho);
    }

    // ================= 2. Recuperação total (recuperarTudo) =================

    public ResultadoTotal recuperarTudo(Reconciler reconciler, RegistoManager registoManager) throws Exception {
        PubSubHub currentHub = this.hub;
        if (currentHub == null) throw new IllegalStateException("PubSubHub não inicializado.");

        // 1. Esperar que as réplicas de replicas.txt se autentiquem (ou ESPERA_MANIFESTO_MS).
        esperarReplicas(currentHub);

        // 2. Publicar MANIFESTO? em tpf-ctl e recolher respostas durante ESPERA_MANIFESTO_MS.
        //    A resposta é a mensagem MANIFESTO (sem campo <pedido>), por isso usa-se a chave fixa.
        String pedidoManifesto = pedidos.novoId();
        var coletivoManifesto = pedidos.<Wire.Manifesto>abrirColetivo(PedidoHub.CHAVE_MANIFESTO, Wire.ESPERA_MANIFESTO_MS);
        currentHub.publish("tpf-ctl", new Wire.ManifestoPedido(pedidoManifesto).encode());
        List<PedidoHub.Resposta<Wire.Manifesto>> respostasManifesto =
                PedidoHub.recolherColetivo(coletivoManifesto, Wire.ESPERA_MANIFESTO_MS);

        // 3. Aceitar a versão mais alta que autentica com a master key; ignorar antigas/adulteradas/forjadas.
        long melhorVersao = -1L;
        byte[] melhorPlainCatalogo = null;
        for (PedidoHub.Resposta<Wire.Manifesto> r : respostasManifesto) {
            Wire.Manifesto m = r.valor();
            try {
                String sha = Wire.sha256Hex(m.dados());
                if (!sha.equalsIgnoreCase(m.chunkId())) { eventos.accept("INTEGRIDADE;" + m.chunkId() + ";" + r.replicaAutenticada()); continue; }
                byte[] padded = ChunkCrypto.open(m.chunkId(), m.dados(), m.salt(),
                        m.nonce(), m.versaoChave(), masterKey);
                byte[] plain = removerPadding(padded, 0);   // catálogo vazio é um manifesto válido
                // Valida que o conteúdo desserializa como catálogo antes de aceitar.
                Catalog.deManifesto(plain);
                eventos.accept("MANIFESTO_RECEBIDO;" + m.versao() + ";" + r.replicaAutenticada());
                if (m.versao() > melhorVersao || (Wire.FALHA_PRIMEIRO_MANIFESTO && melhorPlainCatalogo == null)) {
                    melhorVersao = m.versao();
                    melhorPlainCatalogo = plain;
                }
                // FALHA 5 (se ligada): fica com o 1.º manifesto que autentica, seja ou não o mais recente.
                if (Wire.FALHA_PRIMEIRO_MANIFESTO) break;
            } catch (Exception ignored) {
                eventos.accept("MANIFESTO_IGNORADO;" + m.versao() + ";" + r.replicaAutenticada());
            }
        }

        if (melhorPlainCatalogo == null) {
            // Nada que autentique: NÃO tocar em registos.log/catalogo.txt e NÃO apagar chunks "desconhecidos".
            eventos.accept("ERRO;recuperarTudo;sem_manifesto_valido");
            if (reconciler != null) {
                reconciler.setApagarDesconhecidos(false);
                reconciler.bloquearManifestos();   // não sobrepor os manifestos das réplicas com um catálogo vazio
            }
            eventos.accept("RECUPERACAO_FALHOU: manifestos suspensos; verifica a master.key e reinicia o líder");
            return new ResultadoTotal(0L, 0L, 0);
        }
        eventos.accept("MANIFESTO_ESCOLHIDO;" + melhorVersao);

        List<EntradaCatalogo> entradasRecuperadas = new ArrayList<>(Catalog.deManifesto(melhorPlainCatalogo));

        catalogo.substituirCatalogo(entradasRecuperadas);
        if (melhorVersao > 0) {
            catalogo.garantirVersaoSuperiorA(melhorVersao);
        }

        // 4. Publicar INVENTARIO? e aplicar onInventario a cada resposta.
        String pedidoInv = pedidos.novoId();
        var coletivoInv = pedidos.<Wire.Inventario>abrirColetivo(pedidoInv, Wire.ESPERA_MANIFESTO_MS);
        currentHub.publish("tpf-ctl", new Wire.InventarioPedido(pedidoInv).encode());
        List<PedidoHub.Resposta<Wire.Inventario>> respostasInv =
                PedidoHub.recolherColetivo(coletivoInv, Wire.ESPERA_MANIFESTO_MS);

        if (reconciler != null) {
            for (PedidoHub.Resposta<Wire.Inventario> r : respostasInv) {
                reconciler.onInventario(r.replicaAutenticada(), r.valor().chunkIds());
            }
        }

        // 5. Obter todos os chunks do catálogo com pedirChunk.
        Map<Long, Registo> todosRegistos = new TreeMap<>();
        for (EntradaCatalogo entrada : catalogo.todasEntradas()) {
            ChunkRecuperado rec = pedirChunk(entrada.chunkId(), entrada.replicas(), null, null);
            if (rec == null) {
                eventos.accept("ERRO;recuperarTudo;chunk_indisponivel=" + entrada.chunkId());
                continue;
            }
            for (Registo reg : rec.registos()) {
                todosRegistos.put(reg.lsn(), reg);
            }
        }

        // 6. Reescrever registos.log e catalogo.txt de forma atómica e retomar LSN.
        List<Registo> ordenados = List.copyOf(todosRegistos.values());
        Path logAtual = pastaDados.resolve("registos.log");
        if (Files.exists(logAtual) && Files.size(logAtual) > 0) {      // nunca perder um log existente
            Files.copy(logAtual, pastaDados.resolve("registos.log.bak-" + System.currentTimeMillis()));
        }
        escreverRegistosLogAtomico(ordenados);
        catalogo.gravarAtomico();

        long ultimoLsn = ordenados.isEmpty() ? 0L : ordenados.get(ordenados.size() - 1).lsn();
        if (registoManager != null) {
            registoManager.retomarPosRecuperacao(ultimoLsn);
        }

        long lsnDe = ordenados.isEmpty() ? 0L : ordenados.get(0).lsn();
        long lsnAte = ultimoLsn;
        int nRegistos = ordenados.size();

        // 7. Registar RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>.
        eventos.accept("RECUPERADO;" + lsnDe + ";" + lsnAte + ";" + nRegistos);
        return new ResultadoTotal(lsnDe, lsnAte, nRegistos);
    }

    /** Espera (até ESPERA_REPLICAS_RECUPERACAO_MS, sai logo que todas estejam ligadas) que todas as réplicas de replicas.txt estejam autenticadas. */
    private void esperarReplicas(PubSubHub currentHub) throws Exception {
        Path replicasTxt = pastaDados.resolve("replicas.txt");
        List<String> ids = new ArrayList<>();
        if (Files.exists(replicasTxt)) {
            for (String l : Files.readAllLines(replicasTxt, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) ids.add(l.split(";", -1)[0]);
            }
        }
        long limite = System.currentTimeMillis() + Math.max(Wire.ESPERA_MANIFESTO_MS, Wire.ESPERA_REPLICAS_RECUPERACAO_MS);
        while (System.currentTimeMillis() < limite) {
            boolean todas = !ids.isEmpty();
            for (String id : ids) if (!currentHub.estaLigada(id)) { todas = false; break; }
            if (todas) break;
            Thread.sleep(250);
        }
        Thread.sleep(1_000);   // dá tempo a SUB;tpf-ctl e ao primeiro HB
        eventos.accept("RECUPERACAO réplicas ligadas: "
                + ids.stream().filter(currentHub::estaLigada).toList() + " de " + ids);
    }

    private void escreverRegistosLogAtomico(List<Registo> registos) throws IOException {
        Files.createDirectories(pastaDados);
        Path logPath = pastaDados.resolve("registos.log");
        Path tmp = logPath.resolveSibling(logPath.getFileName() + ".tmp");

        StringBuilder sb = new StringBuilder();
        for (Registo r : registos) {
            sb.append(r.lsn()).append(';')
                    .append(r.instante()).append(';')
                    .append(Base64.getEncoder().encodeToString(r.autor().getBytes(StandardCharsets.UTF_8))).append(';')
                    .append(Base64.getEncoder().encodeToString(r.canal().getBytes(StandardCharsets.UTF_8))).append(';')
                    .append(Base64.getEncoder().encodeToString(r.texto().getBytes(StandardCharsets.UTF_8)))
                    .append(System.lineSeparator());
        }

        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
            ch.force(true);
        }
        Files.move(tmp, logPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}