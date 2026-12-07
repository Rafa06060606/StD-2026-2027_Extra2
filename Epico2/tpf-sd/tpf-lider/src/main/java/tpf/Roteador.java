package tpf;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Encaminha as mensagens que as réplicas publicam em tpf-lider (já com o id AUTENTICADO da ligação)
 * para quem as trata. Estava dentro do LeaderBot; saiu para aqui para poder ser testado sem Discord.
 *
 *   HB, ACK     -> ReplicationManager (escrita/reparação, estado das réplicas)
 *   DATA, POSSE -> PedidoHub, pedido único (FETCH / POSSE?)
 *   MANIFESTO   -> PedidoHub, pedido coletivo de chave fixa (a mensagem não leva <pedido>)
 *   INVENTARIO  -> PedidoHub se for resposta a um INVENTARIO? aberto (a Recovery aplica);
 *                  caso contrário (espontâneo, ao ligar) -> Reconciler.onInventario,
 *                  EXCETO durante a recuperação total (catálogo ainda vazio: apagaria tudo).
 */
public final class Roteador {

    private final ReplicationManager replicacao;
    private final PedidoHub pedidos;
    private final AtomicBoolean recuperando;
    private final Consumer<String> eventos;
    private volatile Reconciler reconciler;

    public Roteador(ReplicationManager replicacao, PedidoHub pedidos,
                    AtomicBoolean recuperando, Consumer<String> eventos) {
        this.replicacao = replicacao;
        this.pedidos = pedidos;
        this.recuperando = recuperando;
        this.eventos = eventos;
    }

    public void setReconciler(Reconciler r) { this.reconciler = r; }

    public void encaminhar(String idLigacao, String msg) {
        String tipo = Wire.tipo(msg);
        switch (tipo) {
            case "HB", "ACK" -> replicacao.onLider(idLigacao, msg);
            case "DATA" -> {
                try {
                    Wire.Data d = Wire.Data.decode(msg);
                    pedidos.completarUnico(idLigacao, d.replica(), d.pedido(), d);
                } catch (Exception e) {
                    eventos.accept("ERRO DATA de " + idLigacao + ": " + e);
                }
            }
            case "POSSE" -> {
                try {
                    Wire.Posse p = Wire.Posse.decode(msg);
                    pedidos.completarUnico(idLigacao, p.replica(), p.pedido(), p);
                } catch (Exception e) {
                    eventos.accept("ERRO POSSE de " + idLigacao + ": " + e);
                }
            }
            case "MANIFESTO" -> {
                try {
                    Wire.Manifesto m = Wire.Manifesto.decode(msg);
                    // Sem campo <replica> na mensagem: a identidade é a da ligação.
                    pedidos.adicionarColetivo(idLigacao, idLigacao, PedidoHub.CHAVE_MANIFESTO, m);
                } catch (Exception e) {
                    eventos.accept("ERRO MANIFESTO de " + idLigacao + ": " + e);
                }
            }
            case "INVENTARIO" -> {
                try {
                    Wire.Inventario inv = Wire.Inventario.decode(msg);
                    if (!idLigacao.equals(inv.replica())) {
                        eventos.accept("RESPOSTA_REJEITADA INVENTARIO ligacao=" + idLigacao
                                + " declarada=" + inv.replica());
                        return;
                    }
                    boolean recolhido = pedidos.adicionarColetivo(idLigacao, inv.replica(), inv.pedido(), inv);
                    Reconciler r = reconciler;
                    if (!recolhido && r != null && !recuperando.get()) {
                        eventos.accept("INVENTARIO " + idLigacao + " " + inv.chunkIds().size() + " chunks");
                        r.onInventario(idLigacao, inv.chunkIds());
                    }
                } catch (Exception e) {
                    eventos.accept("ERRO INVENTARIO de " + idLigacao + ": " + e);
                }
            }
            default -> replicacao.onLider(idLigacao, msg);
        }
    }
}