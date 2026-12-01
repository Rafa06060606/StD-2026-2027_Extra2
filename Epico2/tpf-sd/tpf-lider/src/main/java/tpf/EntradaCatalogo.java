package tpf;

import java.util.List;

/** Linha do catálogo: chunkId;lsnDe;lsnAte;tamanho;replicas;estado */
public record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
                              List<String> replicas, EstadoChunk estado) {
    public EntradaCatalogo {
        replicas = List.copyOf(replicas);
    }

    public int copias() { return replicas.size(); }

    /** Derivado do número de cópias; não é um estado. */
    public boolean subreplicado(int r) { return replicas.size() < r; }

    String paraLinha() {
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                + String.join(",", replicas) + ";" + estado;
    }

    static EntradaCatalogo deLinha(String linha) {
        String[] p = linha.split(";", -1);
        if (p.length != 6) throw new IllegalArgumentException("Linha inválida: " + linha);
        List<String> reps = p[4].isEmpty() ? List.of() : List.of(p[4].split(","));
        return new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                Long.parseLong(p[3]), reps, EstadoChunk.valueOf(p[5]));
    }
}