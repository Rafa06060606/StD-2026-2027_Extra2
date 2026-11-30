package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import javax.xml.catalog.Catalog;

/**
 * Caminho de escrita replicada. Threads: agendador (chunkSelado, expirar) e
 * callbacks do WebSocket (onLider). O estado por chunk é protegido pelo lock deste objeto.
 * Ordem de locks: ReplicationManager -> ReplicaRegistry / Catalog (nunca ao contrário).
 */
public final class ReplicationManager {

    private static final class Estado {
        final String chunkId; final long tamanho;
        final Set<String> tentadas = new LinkedHashSet<>();
        final Set<String> enviadas = new HashSet<>();
        final Set<String> pendentes = new HashSet<>();
        int ronda = 0;
        ScheduledFuture<?> timeout;
        Estado(String chunkId, long tamanho) { this.chunkId = chunkId; this.tamanho = tamanho; }
    }

    private final Path selados;
    private final Catalog catalogo;
    private final ReplicaRegistry registo;
    private final ScheduledExecutorService agendador;
    private final Consumer<String> eventos;
    private volatile PubSubHub hub;
    private final Map<String, Estado> chunks = new HashMap<>();

    public ReplicationManager(Path selados, Catalog catalogo, ReplicaRegistry registo,
                              ScheduledExecutorService agendador, Consumer<String> eventos) {
        this.selados = selados; this.catalogo = catalogo; this.registo = registo;
        this.agendador = agendador; this.eventos = eventos;
    }

    public void setHub(PubSubHub hub) { this.hub = hub; }

    /** Chamado pelo RegistoManager; o trabalho corre noutra thread. */
    public void chunkSelado(String chunkId, long lsnDe, long lsnAte) {
        agendador.execute(() -> {
            try {
                long tamanho = Files.size(selados.resolve(chunkId + ".bin"));
                catalogo.adicionar(chunkId, lsnDe, lsnAte, tamanho);
                synchronized (this) {
                    Estado e = new Estado(chunkId, tamanho);
                    chunks.put(chunkId, e);
                    ronda(e, Wire.r());
                }
            } catch (Exception ex) {
                eventos.accept("ERRO replicação " + chunkId + ": " + ex);
            }
        });
    }

    /** Chamar com o lock tomado. */
    private void ronda(Estado e, int quantas) {
        e.ronda++;
        if (e.ronda > 1) eventos.accept("RONDA " + e.chunkId + " " + e.ronda);

        List<String> escolhidas = registo.reserveAndChoose(e.chunkId, e.tamanho, quantas, e.tentadas);
        int r = Wire.r();
        int n = catalogo.copias(e.chunkId).size() + escolhidas.size();
        if (n < r) eventos.accept("SUBREPLICADO " + e.chunkId + " " + n + "/" + r);

        if (!escolhidas.isEmpty()) {
            String msg;
            try {
                String hdr = Base64.getEncoder().encodeToString(Files.readAllBytes(selados.resolve(e.chunkId + ".hdr")));
                String bin = Base64.getEncoder().encodeToString(Files.readAllBytes(selados.resolve(e.chunkId + ".bin")));
                msg = "STORE;" + e.chunkId + ";" + hdr + ";" + bin;
            } catch (Exception ex) {
                for (String id : escolhidas) registo.libertar(id, e.tamanho);
                eventos.accept("ERRO a ler " + e.chunkId + ": " + ex);
                return;
            }
            for (String id : escolhidas) {
                e.tentadas.add(id);
                if (hub.publish("tpf-r-" + id, msg) > 0) {
                    e.enviadas.add(id);
                    e.pendentes.add(id);
                    eventos.accept("STORE " + e.chunkId + " -> " + id);
                } else {
                    registo.libertar(id, e.tamanho);
                    eventos.accept("STORE-NAO-ENVIADO " + e.chunkId + " -> " + id);
                }
            }
        }
        e.timeout = agendador.schedule(() -> expirar(e), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void expirar(Estado e) {
        try {
            synchronized (this) {
                if (chunks.get(e.chunkId) != e) return;
                for (String id : e.pendentes) registo.libertar(id, e.tamanho);
                e.pendentes.clear();

                int confirmadas = catalogo.copias(e.chunkId).size();
                int r = Wire.r();
                if (confirmadas >= r) { chunks.remove(e.chunkId); return; }
                if (e.ronda >= Wire.MAX_RONDAS) {
                    eventos.accept("DESISTIU " + e.chunkId + " " + confirmadas + "/" + r);
                    chunks.remove(e.chunkId);
                    return;
                }
                ronda(e, r - confirmadas);
            }
        } catch (Throwable t) {
            eventos.accept("ERRO timeout " + e.chunkId + ": " + t);
        }
    }

    /** idLigacao é o id autenticado; o id escrito na mensagem nunca decide nada. */
    public void onLider(String idLigacao, String msg) {
        try {
            String[] p = msg.split(";", -1);
            switch (p[0]) {
                case "HB" -> {
                    if (p.length == 4 && hub.estaRegistada(idLigacao))
                        registo.onHeartbeat(idLigacao, Long.parseLong(p[2]), Long.parseLong(p[3]));
                }
                case "INVENTARIO" -> eventos.accept("INVENTARIO " + idLigacao + " "
                        + (p.length > 2 && !p[2].isEmpty() ? p[2].split(",").length : 0) + " chunks");
                case "ACK" -> { if (p.length == 4) ack(idLigacao, p[1], p[2], p[3]); }
                default -> eventos.accept("ERRO mensagem desconhecida de " + idLigacao + ": " + p[0]);
            }
        } catch (Exception ex) {
            eventos.accept("ERRO onLider " + idLigacao + ": " + ex);
        }
    }
    // 3 validações: hash == chunkId, id da mensagem == id AUTENTICADO da ligação, e STORE enviado a esta réplica. Só então a cópia conta.

    private void ack(String idLigacao, String idMsg, String chunkId, String hash) throws Exception {
        synchronized (this) {
            Estado e = chunks.get(chunkId);
            if (e == null) { rejeitar(chunkId, idLigacao, "chunk desconhecido ou já completo"); return; }
            if (!hash.equals(chunkId)) { rejeitar(chunkId, idLigacao, "hash diferente do chunkId"); return; }
            if (!idMsg.equals(idLigacao)) { rejeitar(chunkId, idLigacao, "id na mensagem (" + idMsg + ") difere do da ligação"); return; }
            if (!e.enviadas.contains(idLigacao)) { rejeitar(chunkId, idLigacao, "STORE não enviado a esta réplica"); return; }

            if (e.pendentes.remove(idLigacao)) registo.confirmarReserva(idLigacao, e.tamanho);
            eventos.accept("ACK " + chunkId + " " + idLigacao);
            catalogo.confirmar(chunkId, idLigacao);

            if (catalogo.copias(chunkId).size() >= Wire.r()) {
                if (e.timeout != null) e.timeout.cancel(false);
                chunks.remove(chunkId);
            }
        }
    }

    private void rejeitar(String chunkId, String id, String motivo) {
        eventos.accept("ACK-REJEITADO " + chunkId + " " + id + " " + motivo);
    }
}