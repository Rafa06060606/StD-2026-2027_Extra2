package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/** Rendezvous hashing ponderado pelo espaço livre. Função pura e determinística. */
public final class Placement {

    /** Candidato à colocação: id e espaço livre efetivo (quota - usados - reservados). */
    public record Candidata(String id, long livre) { }

    private static final double DOIS_53 = (double) (1L << 53);

    private Placement() { }

    public static List<String> choose(String chunkId, long tamanho, int count,
                                      List<Candidata> vivas, Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    /** Versão com alfa explícito, para a experiência 5 (α = 0, 1, 2) sem reiniciar a JVM. */
    public static List<String> choose(String chunkId, long tamanho, int count,
                                      List<Candidata> vivas, Set<String> exclude, double alfa) {
        record Pontuada(String id, double score) { }

        List<Pontuada> pontuadas = new ArrayList<>();
        for (Candidata c : vivas) {
            if (exclude.contains(c.id())) continue;
            if (c.livre() < tamanho + Wire.MARGEM_BYTES) continue;
            pontuadas.add(new Pontuada(c.id(), pontuacao(chunkId, c, alfa)));
        }

        // Ordem decrescente; desempate por id para ser sempre determinístico.
        pontuadas.sort(Comparator.comparingDouble(Pontuada::score).reversed()
                .thenComparing(Pontuada::id));

        List<String> resultado = new ArrayList<>();
        for (int i = 0; i < Math.min(count, pontuadas.size()); i++) {
            resultado.add(pontuadas.get(i).id());
        }
        return resultado;
    }

    private static double pontuacao(String chunkId, Candidata c, double alfa) {
        double u = uniforme(chunkId, c.id());
        return Math.pow((double) c.livre(), alfa) / -Math.log(u);
    }

    /** Primeiros 53 bits de SHA-256(chunkId + "|" + replicaId), mapeados para ]0,1[. */
    static double uniforme(String chunkId, String replicaId) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
            long primeiros64 = ByteBuffer.wrap(h, 0, 8).getLong();
            long v = primeiros64 >>> 11;               // 64 - 11 = 53 bits
            return (v + 0.5) / DOIS_53;                // estritamente em ]0,1[
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }
}