package tpf;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Coordena pedidos do líder às réplicas e respetivas respostas, descartando
 * respostas atrasadas ou expiradas e validando sempre a identidade autenticada.
 */
public final class PedidoHub {

    public record Resposta<T>(String replicaAutenticada, T valor) { }

    /**
     * A resposta a MANIFESTO? é a própria mensagem MANIFESTO, que (pelo enunciado) NÃO leva o campo
     * <pedido>. Por isso o pedido coletivo dos manifestos usa esta chave fixa em vez de "pN".
     */
    public static final String CHAVE_MANIFESTO = "manifesto";

    private static final class PedidoUnico<T> {
        final CompletableFuture<Resposta<T>> futuro = new CompletableFuture<>();
        volatile boolean expirado = false;
    }

    /** Pedido coletivo aberto (público para as classes que o recebem de abrirColetivo). */
    public static final class PedidoColetivo<T> {
        final List<Resposta<T>> respostas = Collections.synchronizedList(new ArrayList<>());
        volatile boolean encerrado = false;
    }

    private final AtomicLong seq = new AtomicLong(0);
    private final ScheduledExecutorService agendador;
    private final Consumer<String> eventos;
    private final Map<String, PedidoUnico<?>> unicos = new ConcurrentHashMap<>();
    private final Map<String, PedidoColetivo<?>> coletivos = new ConcurrentHashMap<>();

    public PedidoHub(ScheduledExecutorService agendador, Consumer<String> eventos) {
        this.agendador = agendador;
        this.eventos = eventos;
    }

    public String novoId() {
        return "p" + seq.incrementAndGet();
    }

    /** Regista um pedido à espera de uma única resposta até timeoutMs. */
    public <T> CompletableFuture<Resposta<T>> aguardarUnico(String pedidoId, long timeoutMs) {
        PedidoUnico<T> p = new PedidoUnico<>();
        unicos.put(pedidoId, p);
        agendador.schedule(() -> {
            p.expirado = true;
            PedidoUnico<?> removida = unicos.remove(pedidoId);
            if (removida != null && !removida.futuro.isDone()) {
                removida.futuro.cancel(false);
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);
        return p.futuro;
    }

    /** Regista um pedido coletivo (ex.: MANIFESTO?, INVENTARIO?) durante janelaMs. */
    public <T> PedidoColetivo<T> abrirColetivo(String pedidoId, long janelaMs) {
        PedidoColetivo<T> p = new PedidoColetivo<>();
        coletivos.put(pedidoId, p);
        agendador.schedule(() -> {
            p.encerrado = true;
            coletivos.remove(pedidoId);
        }, janelaMs, TimeUnit.MILLISECONDS);
        return p;
    }

    /**
     * Entrega uma resposta a um pedido único.
     * Devolve true se foi aceite, ou false se foi descartada (desconhecida, expirada
     * ou com identidade incompatível).
     */
    @SuppressWarnings("unchecked")
    public <T> boolean completarUnico(String idAutenticado, String replicaDeclarada,
                                    String pedidoId, T valor) {
        if (!idAutenticado.equals(replicaDeclarada)) {
            eventos.accept("RESPOSTA_REJEITADA pedido=" + pedidoId + " ligacao="
                    + idAutenticado + " declarada=" + replicaDeclarada);
            return false;
        }
        PedidoUnico<?> raw = unicos.get(pedidoId);
        if (raw == null || raw.expirado || raw.futuro.isDone()) {
            return false; // resposta atrasada ou já expirada: descartar
        }
        PedidoUnico<T> p = (PedidoUnico<T>) raw;
        unicos.remove(pedidoId, raw);
        return p.futuro.complete(new Resposta<>(idAutenticado, valor));
    }

    /**
     * Acrescenta uma resposta a um pedido coletivo se ainda estiver dentro da janela.
     */
    @SuppressWarnings("unchecked")
    public <T> boolean adicionarColetivo(String idAutenticado, String replicaDeclarada,
                                      String pedidoId, T valor) {
        if (!idAutenticado.equals(replicaDeclarada)) {
            eventos.accept("RESPOSTA_REJEITADA pedido=" + pedidoId + " ligacao="
                    + idAutenticado + " declarada=" + replicaDeclarada);
            return false;
        }
        PedidoColetivo<?> raw = coletivos.get(pedidoId);
        if (raw == null || raw.encerrado) {
            return false; // resposta atrasada: descartar
        }
        PedidoColetivo<T> p = (PedidoColetivo<T>) raw;
        p.respostas.add(new Resposta<>(idAutenticado, valor));
        return true;
    }

    public static <T> List<Resposta<T>> recolherColetivo(PedidoColetivo<T> coletivo, long janelaMs) {
        long deadline = System.currentTimeMillis() + janelaMs;
        while (!coletivo.encerrado && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(Math.min(100L, Math.max(10L, deadline - System.currentTimeMillis())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        coletivo.encerrado = true;
        synchronized (coletivo.respostas) {
            return List.copyOf(coletivo.respostas);
        }
    }
}