package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Caminho de escrita replicada E de reparação. Threads: agendador (chunkSelado, expirar),
 * Reconciler (reparar) e callbacks do WebSocket (onLider). O estado por chunk é protegido
 * pelo lock deste objeto.
 * Ordem de locks: ReplicationManager -> ReplicaRegistry / Catalog (nunca ao contrário).
 *
 * E2-04: a reparação passa pelo MESMO caminho da escrita (STORE -> ACK validado -> catálogo),
 * em vez de o Reconciler inscrever a cópia no catálogo sem confirmação.
 */
public final class ReplicationManager {

    private static final class Estado {
        final String chunkId; final long tamanho;
        final Set<String> tentadas = new LinkedHashSet<>();
        final Set<String> enviadas = new HashSet<>();
        final Set<String> pendentes = new HashSet<>();
        /** true = reparação pedida pelo Reconciler (uma só ronda; a seguinte decide o Reconciler). */
        boolean reparacao;
        /** Origem dos bytes numa reparação (selados ou id de réplica), só para o evento REPARACAO. */
        String origem;
        /** Mensagem STORE já montada (reparação com bytes obtidos por FETCH). null = ler de selados/. */
        String storePronto;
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

    /** O chunk tem uma escrita ou reparação a meio (STORE enviado, ACK ainda possível)? */
    public synchronized boolean emCurso(String chunkId) {
        return chunks.containsKey(chunkId);
    }

    /** Reparações a meio (para o /estado). */
    public synchronized int reparacoesEmCurso() {
        int n = 0;
        for (Estado e : chunks.values()) if (e.reparacao) n++;
        return n;
    }

    /**
     * Pedido do Reconciler: pôr 'quantas' cópias novas de um chunk em réplicas que ainda não o têm.
     * 'jaTem' são TODAS as réplicas que o catálogo lista (inclui as MORTA): nunca são destino.
     * Devolve os destinos a quem o STORE foi enviado (vazio = nada feito, o Reconciler tenta
     * na ronda seguinte). A cópia só entra no catálogo quando o ACK válido chegar (ack()).
     */
    public List<String> reparar(String chunkId, long tamanho, int quantas, Set<String> jaTem,
                                String origem, byte[] hdrBytes, byte[] binBytes) {
        String pronto = null;
        if (hdrBytes != null && binBytes != null) {
            pronto = "STORE;" + chunkId + ";" + Base64.getEncoder().encodeToString(hdrBytes)
                    + ";" + Base64.getEncoder().encodeToString(binBytes);
        }
        synchronized (this) {
            if (chunks.containsKey(chunkId)) return List.of();
            Estado e = new Estado(chunkId, tamanho);
            e.reparacao = true;
            e.origem = origem;
            e.storePronto = pronto;
            e.tentadas.addAll(jaTem);
            chunks.put(chunkId, e);
            ronda(e, quantas);
            if (e.enviadas.isEmpty()) {            // ninguém recebeu: não deixar Estado pendurado
                if (e.timeout != null) e.timeout.cancel(false);
                chunks.remove(chunkId);
                return List.of();
            }
            return List.copyOf(e.enviadas);
        }
    }

    /** Chamar com o lock tomado. */
    private void ronda(Estado e, int quantas) {
        e.ronda++;
        if (e.ronda > 1) eventos.accept("RONDA " + e.chunkId + " " + e.ronda);

        List<String> escolhidas = registo.reserveAndChoose(e.chunkId, e.tamanho, quantas, e.tentadas);
        int r = Wire.r();
        int n = catalogo.copias(e.chunkId).size() + escolhidas.size();
        if (!e.reparacao && n < r) eventos.accept("SUBREPLICADO " + e.chunkId + " " + n + "/" + r);

        if (!escolhidas.isEmpty()) {
            String msg;
            try {
                if (e.storePronto != null) {
                    msg = e.storePronto;
                } else {
                    String hdr = Base64.getEncoder().encodeToString(Files.readAllBytes(selados.resolve(e.chunkId + ".hdr")));
                    String bin = Base64.getEncoder().encodeToString(Files.readAllBytes(selados.resolve(e.chunkId + ".bin")));
                    msg = "STORE;" + e.chunkId + ";" + hdr + ";" + bin;
                }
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
                    if (e.reparacao) eventos.accept("REPARACAO;" + e.chunkId + ";" + e.origem + ";" + id);
                    else eventos.accept("STORE " + e.chunkId + " -> " + id);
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

                if (e.reparacao) {                 // uma só ronda: o Reconciler volta a tentar
                    chunks.remove(e.chunkId);
                    return;
                }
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
            String tipo = Wire.tipo(msg);
            switch (tipo) {
                case "HB" -> {
                    Wire.Heartbeat hb = Wire.Heartbeat.decode(msg);
                    if (hb.replica().equals(idLigacao) && hub.estaRegistada(idLigacao)) {
                        registo.onHeartbeat(idLigacao, hb.usados(), hb.quota(), hb.versaoManifesto());
                    }
                }
                case "ACK" -> {
                    String[] p = msg.split(";", -1);
                    if (p.length == 4) ack(idLigacao, p[1], p[2], p[3]);
                }
                default -> eventos.accept("ERRO mensagem desconhecida de " + idLigacao + ": " + tipo);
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

            // Escrita: completa quando há R cópias. Reparação: quando já não há ACK pendentes
            // (o catálogo pode já ter R cópias "no papel" por causa de réplicas MORTA).
            boolean completo = e.reparacao ? e.pendentes.isEmpty()
                                           : catalogo.copias(chunkId).size() >= Wire.r();
            if (completo) {
                if (e.timeout != null) e.timeout.cancel(false);
                chunks.remove(chunkId);
            }
        }
    }

    private void rejeitar(String chunkId, String id, String motivo) {
        eventos.accept("ACK-REJEITADO " + chunkId + " " + id + " " + motivo);
    }
}