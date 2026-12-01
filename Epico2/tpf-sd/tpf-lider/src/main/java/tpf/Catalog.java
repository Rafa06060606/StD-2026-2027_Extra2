package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;

/**
 * Catálogo do líder. Partilhado pela thread de selagem (adicionar), pelas callbacks
 * do WebSocket (confirmar), pelos temporizadores de ACK (copias) e pelo JDA (/estado).
 * Sincronização: todos os métodos públicos são synchronized no próprio catálogo.
 */
public final class Catalog {

    /** Resultado de confirmar(), para o chamador saber o que mudou. */
    public record Resultado(boolean novaCopia, boolean tornouDuravel) { }

    private final Path ficheiro;
    private final Consumer<String> eventos;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path ficheiro, Consumer<String> eventos) throws IOException {
        this.ficheiro = ficheiro;
        this.eventos = eventos;
        carregar();
    }

    private void carregar() throws IOException {
        if (!Files.exists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            EntradaCatalogo e = EntradaCatalogo.deLinha(linha);
            entradas.put(e.chunkId(), e);
        }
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
     * Um chunk que já é DURAVEL mantém-se DURAVEL (a reconciliação é de outro sprint).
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

    public synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    public synchronized Optional<EntradaCatalogo> obter(String chunkId) {
        return Optional.ofNullable(entradas.get(chunkId));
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