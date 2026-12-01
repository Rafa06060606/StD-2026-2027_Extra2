package tpf;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Verifica periodicamente se a réplica deixou de enviar heartbeats. */
final class HeartbeatMonitor {
    private final ReplicaRegistry registo;
    private final String id;
    private final ScheduledExecutorService agendador;
    private ScheduledFuture<?> tarefa;

    HeartbeatMonitor(ReplicaRegistry registo, String id, ScheduledExecutorService agendador) {
        this.registo = registo;
        this.id = id;
        this.agendador = agendador;
    }

    void start() {
        long periodo = Math.max(100, Wire.PERIODO_HB_MS / 2);
        tarefa = agendador.scheduleWithFixedDelay(this::verificar, periodo, periodo, TimeUnit.MILLISECONDS);
    }

    private void verificar() {
        // Uma exceção não apanhada cancelava silenciosamente o agendamento.
        try {
            registo.atualizarEstado(id, System.currentTimeMillis());
        } catch (Throwable t) {
            System.err.println("HeartbeatMonitor " + id + ": " + t);
        }
    }

    void stop() {
        if (tarefa != null) tarefa.cancel(false);
    }
}