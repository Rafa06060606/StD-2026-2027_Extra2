package tpf;

import java.util.*;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

/**
 * Estado das réplicas conhecidas. Partilhado por: callbacks do WebSocket (HB, ACK),
 * temporizadores (HeartbeatMonitor, ACK_TIMEOUT), thread de selagem (reserveAndChoose)
 * e eventos JDA (/estado, /replica-remover).
 * Sincronização: todos os métodos públicos são synchronized no próprio registo.
 */
public final class ReplicaRegistry {

    /** Cópia imutável para leitura fora do lock (ex.: /estado, recuperação). */
    public record Vista(String id, EstadoReplica estado, long quota, long usados,
                        long reservados, long ultimoHb, long versaoManifesto, long intervaloHbMs) {
        public long livre() { return quota - usados - reservados; }
    }

    private static final class Info {
        final String id;
        EstadoReplica estado;      // null = ainda sem estado (réplica nova)
        long quota, usados, reservados, ultimoHb;
        long versaoManifesto;
        long intervaloHbMs = Long.MAX_VALUE;
        Info(String id) { this.id = id; }
        long livre() { return quota - usados - reservados; }
    }

    private final Map<String, Info> replicas = new TreeMap<>();
    private final Map<String, HeartbeatMonitor> monitores = new HashMap<>();
    private final ScheduledExecutorService agendador; // null nos testes
    private final Consumer<String> eventos;

    public ReplicaRegistry(ScheduledExecutorService agendador, Consumer<String> eventos) {
        this.agendador = agendador;
        this.eventos = eventos;
    }

    // ---------- heartbeats e estados ----------

    public void onHeartbeat(String id, long usados, long quota) {
        onHeartbeat(id, usados, quota, 0L, System.currentTimeMillis());
    }

    public void onHeartbeat(String id, long usados, long quota, long versaoManifesto) {
        onHeartbeat(id, usados, quota, versaoManifesto, System.currentTimeMillis());
    }

    /** Atualiza os dados reportados e passa a réplica a VIVA. */
    public synchronized void onHeartbeat(String id, long usados, long quota, long versaoManifesto, long agora) {
        Info i = replicas.get(id);
        if (i == null) {
            i = new Info(id);
            replicas.put(id, i);
            if (agendador != null) {
                HeartbeatMonitor m = new HeartbeatMonitor(this, id, agendador);
                monitores.put(id, m);
                m.start();
            }
        } else if (i.ultimoHb > 0 && agora >= i.ultimoHb) {
            i.intervaloHbMs = agora - i.ultimoHb;
        }
        i.usados = usados;
        i.quota = quota;
        i.versaoManifesto = Math.max(i.versaoManifesto, versaoManifesto);
        i.ultimoHb = agora;
        mudarEstado(i, EstadoReplica.VIVA);
    }

    /** Aplica SUSPEITA_MS e MORTA_MS a todas as réplicas. */
    public synchronized void atualizarEstados(long agora) {
        for (Info i : replicas.values()) avaliar(i, agora);
    }

    /** Usado pelo HeartbeatMonitor da réplica. */
    public synchronized void atualizarEstado(String id, long agora) {
        Info i = replicas.get(id);
        if (i != null) avaliar(i, agora);
    }

    private void avaliar(Info i, long agora) {
        long semHb = agora - i.ultimoHb;
        if (semHb >= Wire.MORTA_MS) {
            mudarEstado(i, EstadoReplica.MORTA);
        } else if (semHb >= Wire.SUSPEITA_MS && i.estado == EstadoReplica.VIVA) {
            mudarEstado(i, EstadoReplica.SUSPEITA);
        }
    }

    private void mudarEstado(Info i, EstadoReplica novo) {
        if (i.estado == novo) return;
        String antigo = i.estado == null ? "NOVA" : i.estado.name();
        i.estado = novo;
        eventos.accept("ESTADO " + i.id + " " + antigo + " -> " + novo);
    }

    // ---------- reservas ----------

    /**
     * Escolha + reserva numa única secção sincronizada. Sem isto, duas threads
     * podiam escolher a mesma réplica com o mesmo livre e ambas reservar,
     * ultrapassando a quota.
     */
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho,
                                                      int count, Set<String> exclude) {
        List<Placement.Candidata> candidatas = new ArrayList<>();
        for (Info i : replicas.values()) {
            if (i.estado != EstadoReplica.MORTA) {
                candidatas.add(new Placement.Candidata(i.id, i.livre()));
            }
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas, exclude);
        if (!Wire.FALHA_SEM_RESERVA) {                       // FALHA 1: sem reserva, duas threads escolhem o mesmo espaço
            for (String id : escolhidas) replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    /** ACK válido: passa tamanho de reservados para usados. */
    public synchronized void confirmarReserva(String id, long tamanho) {
        Info i = replicas.get(id);
        if (i == null) return;
        i.reservados = Math.max(0, i.reservados - tamanho);
        i.usados += tamanho;
    }

    /** ACK_TIMEOUT_MS expirou: devolve a reserva. */
    public synchronized void libertar(String id, long tamanho) {
        Info i = replicas.get(id);
        if (i == null) return;
        i.reservados = Math.max(0, i.reservados - tamanho);
    }

    // ---------- consulta e remoção ----------

    public synchronized List<Vista> snapshot() {
        List<Vista> r = new ArrayList<>();
        for (Info i : replicas.values()) {
            r.add(new Vista(i.id, i.estado, i.quota, i.usados, i.reservados,
                    i.ultimoHb, i.versaoManifesto, i.intervaloHbMs));
        }
        return r;
    }

    public synchronized Optional<Vista> vista(String id) {
        return snapshot().stream().filter(v -> v.id().equals(id)).findFirst();
    }

    /** /replica-remover: deixa de existir para a colocação. */
    public synchronized void remover(String id) {
        replicas.remove(id);
        HeartbeatMonitor m = monitores.remove(id);
        if (m != null) m.stop();
    }
}