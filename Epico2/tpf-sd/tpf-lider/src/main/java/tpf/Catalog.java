package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;

/**
 * Catálogo do líder. Partilhado pela thread de selagem (adicionar), pelas callbacks
 * do WebSocket (confirmar), pelos temporizadores de ACK (copias), pelo Reconciler,
 * pela Recovery e pelo JDA (/estado, /recuperar, /config r).
 * Sincronização: todos os métodos públicos são synchronized no próprio catálogo.
 */
public final class Catalog {

    /** Resultado de confirmar(), para o chamador saber o que mudou. */
    public record Resultado(boolean novaCopia, boolean tornouDuravel) { }

    private final Path ficheiro;
    private final Path ficheiroVersao;
    private final Consumer<String> eventos;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private long versaoManifesto;
    /** Sobe em CADA gravação do catálogo. O Reconciler compara-a com a do último manifesto publicado. */
    private long geracao;

    public Catalog(Path ficheiro, Consumer<String> eventos) throws IOException {
        this.ficheiro = ficheiro;
        Path pasta = ficheiro.toAbsolutePath().getParent();
        this.ficheiroVersao = (pasta != null ? pasta : Path.of(".")).resolve("manifesto.versao");
        this.eventos = eventos;
        carregar();
        this.versaoManifesto = carregarVersao();
    }

    private void carregar() throws IOException {
        if (!Files.exists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            EntradaCatalogo e = EntradaCatalogo.deLinha(linha);
            entradas.put(e.chunkId(), e);
        }
    }

    private long carregarVersao() throws IOException {
        if (!Files.exists(ficheiroVersao)) return 0L;
        String raw = Files.readString(ficheiroVersao, StandardCharsets.UTF_8).trim();
        if (raw.isEmpty()) return 0L;
        return Long.parseLong(raw);
    }

    /** Chunk selado entra com estado SELADO e sem cópias. Idempotente. */
    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho)
            throws IOException {
        if (entradas.containsKey(chunkId)) return;
        entradas.put(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho,
                List.of(), EstadoChunk.SELADO));
        gravarAtomico();
    }

    /**
     * ACK válido: acrescenta a réplica às cópias e verifica a durabilidade.
     * DURAVEL quando ACK >= W_MIN e ACK >= ⌊R/2⌋+1, i.e. >= Wire.acksNecessarios(R).
     */
    public synchronized Resultado confirmar(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || e.replicas().contains(replicaId)) return new Resultado(false, false);

        List<String> reps = new ArrayList<>(e.replicas());
        reps.add(replicaId);

        EstadoChunk estado = e.estado();
        boolean tornou = false;
        if (estado == EstadoChunk.SELADO && reps.size() >= Wire.acksNecessarios(Wire.r())) {
            estado = EstadoChunk.DURAVEL;
            tornou = true;
        }
        entradas.put(chunkId, new EntradaCatalogo(chunkId, e.lsnDe(), e.lsnAte(),
                e.tamanho(), reps, estado));
        gravarAtomico();
        if (tornou) eventos.accept("DURAVEL " + chunkId);
        return new Resultado(true, tornou);
    }

    /** Acrescenta uma réplica confirmada ao chunk (ex.: após reparação) e persiste. */
    public synchronized boolean adicionarReplica(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || e.replicas().contains(replicaId)) return false;
        List<String> reps = new ArrayList<>(e.replicas());
        reps.add(replicaId);
        EstadoChunk estado = e.estado();
        if (estado == EstadoChunk.SELADO && reps.size() >= Wire.acksNecessarios(Wire.r())) {
            estado = EstadoChunk.DURAVEL;
        }
        entradas.put(chunkId, new EntradaCatalogo(chunkId, e.lsnDe(), e.lsnAte(),
                e.tamanho(), reps, estado));
        gravarAtomico();
        return true;
    }

    /** Remove uma réplica do chunk (ex.: posse falhou ou remoção de excesso) e persiste. */
    public synchronized boolean removerReplica(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas().contains(replicaId)) return false;
        List<String> reps = new ArrayList<>(e.replicas());
        reps.remove(replicaId);
        entradas.put(chunkId, new EntradaCatalogo(chunkId, e.lsnDe(), e.lsnAte(),
                e.tamanho(), reps, e.estado()));
        gravarAtomico();
        return true;
    }

    public synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    public synchronized Optional<EntradaCatalogo> obter(String chunkId) {
        return Optional.ofNullable(entradas.get(chunkId));
    }

    /** Devolve as réplicas de chunkId que não estão MORTA (VIVA e SUSPEITA contam). */
    public synchronized List<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || e.replicas().isEmpty()) return List.of();
        Map<String, EstadoReplica> estados = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            estados.put(v.id(), v.estado());
        }
        List<String> ativas = new ArrayList<>();
        for (String rep : e.replicas()) {
            EstadoReplica st = estados.get(rep);
            if (st != EstadoReplica.MORTA) {
                ativas.add(rep);
            }
        }
        return ativas;
    }

    /** Devolve as entradas que cobrem o intervalo [lsnDe, lsnAte], ordenadas por lsnDe. */
    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        if (lsnAte < lsnDe) return List.of();
        List<EntradaCatalogo> resultado = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte() >= lsnDe && e.lsnDe() <= lsnAte) {
                resultado.add(e);
            }
        }
        resultado.sort(Comparator.comparingLong(EntradaCatalogo::lsnDe));
        return resultado;
    }

    public synchronized List<EntradaCatalogo> todasEntradas() {
        return List.copyOf(entradas.values());
    }

    /** Substitui o conteúdo do catálogo (usado na recuperação total) e grava atomicamente. */
    public synchronized void substituirCatalogo(Collection<EntradaCatalogo> novasEntradas) throws IOException {
        entradas.clear();
        for (EntradaCatalogo e : novasEntradas) {
            entradas.put(e.chunkId(), e);
        }
        gravarAtomico();
    }

    // ---------- manifesto e versão ----------

    /** Catálogo serializado + geração a que corresponde (lidos no mesmo instante, sob o lock). */
    public record SnapshotManifesto(long geracao, byte[] dados) { }

    public synchronized SnapshotManifesto snapshotManifesto() {
        return new SnapshotManifesto(geracao, paraManifesto());
    }

    public synchronized long geracao() { return geracao; }

    /** Serializa o catálogo completo para bytes (antes de cifrar com ChunkCrypto). */
    public synchronized byte[] paraManifesto() {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.paraLinha()).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Reconstrói as entradas do catálogo a partir dos bytes decifrados de um manifesto. */
    public static List<EntradaCatalogo> deManifesto(byte[] dados) {
        String texto = new String(dados, StandardCharsets.UTF_8);
        Map<String, EntradaCatalogo> mapa = new LinkedHashMap<>();
        for (String linha : texto.split("\\R")) {
            if (linha.isBlank()) continue;
            EntradaCatalogo e = EntradaCatalogo.deLinha(linha);
            mapa.put(e.chunkId(), e);
        }
        return List.copyOf(mapa.values());
    }

    public synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    /** Incrementa e persiste a versão do manifesto a publicar. */
    public synchronized long proximoManifesto() throws IOException {
        long proxima = versaoManifesto + 1L;
        gravarVersaoAtomico(proxima);
        versaoManifesto = proxima;
        return proxima;
    }

    /** Garante que a próxima versão será superior à mais alta recuperada. */
    public synchronized void garantirVersaoSuperiorA(long versaoRecuperada) throws IOException {
        if (versaoRecuperada >= versaoManifesto) {
            gravarVersaoAtomico(versaoRecuperada);
            versaoManifesto = versaoRecuperada;
        }
    }

    private void gravarVersaoAtomico(long versao) throws IOException {
        Path pasta = ficheiroVersao.toAbsolutePath().getParent();
        if (pasta != null) Files.createDirectories(pasta);
        Path tmp = ficheiroVersao.resolveSibling(ficheiroVersao.getFileName() + ".tmp");
        Files.writeString(tmp, Long.toString(versao), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        Files.move(tmp, ficheiroVersao, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
    }

    // ---------- contagens para /estado ----------

    public synchronized long contar(EstadoChunk estado) {
        return entradas.values().stream().filter(e -> e.estado() == estado).count();
    }

    public synchronized long subreplicados() {
        int r = Wire.r();
        return entradas.values().stream().filter(e -> e.subreplicado(r)).count();
    }

    public synchronized long chunksNa(String replicaId) {
        return entradas.values().stream().filter(e -> e.replicas().contains(replicaId)).count();
    }

    // ---------- persistência ----------

    /** Reescreve o ficheiro inteiro: temporário + ATOMIC_MOVE. Chamar com o lock tomado. */
    public synchronized void gravarAtomico() throws IOException {
        geracao++;
        Path pasta = ficheiro.toAbsolutePath().getParent();
        if (pasta != null) Files.createDirectories(pasta);
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.paraLinha()).append('\n');

        Path tmp = ficheiro.resolveSibling(ficheiro.getFileName() + ".tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        Files.move(tmp, ficheiro, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
    }
}