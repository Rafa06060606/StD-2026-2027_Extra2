package tpf;

import java.util.List;

/** Teste do Sprint E2-04: encode/decode de todas as mensagens novas. Corre com main. */
public class WireTeste {
    static int falhas = 0;

    static void verifica(boolean ok, String nome) {
        System.out.println((ok ? "OK    " : "FALHOU ") + nome);
        if (!ok) falhas++;
    }

    static boolean lanca(Runnable r) {
        try { r.run(); return false; } catch (IllegalArgumentException e) { return true; }
    }

    public static void main(String[] args) {
        byte[] salt = new byte[32]; byte[] nonce = new byte[12]; byte[] dados = {1, 2, 3, (byte) 255};
        String id = "a".repeat(64);

        var hb = new Wire.Heartbeat("r1", 100, 5000, 7);
        verifica(Wire.Heartbeat.decode(hb.encode()).equals(hb), "HB ida e volta");

        var f = new Wire.Fetch("p1", id);
        verifica(Wire.Fetch.decode(f.encode()).equals(f), "FETCH ida e volta");

        var d = Wire.Data.decode(new Wire.Data("r2", "p1", id, 1, salt, nonce, dados).encode());
        verifica(d.replica().equals("r2") && d.chunkId().equals(id) && d.versaoChave() == 1
                && d.salt().length == 32 && d.nonce().length == 12 && d.dados()[3] == (byte) 255, "DATA ida e volta");

        verifica(Wire.Delete.decode(new Wire.Delete(id).encode()).chunkId().equals(id), "DELETE ida e volta");

        var m = Wire.Manifesto.decode(new Wire.Manifesto(3, id, 1, salt, nonce, dados).encode());
        verifica(m.versao() == 3 && m.dados().length == 4, "MANIFESTO ida e volta");

        verifica(Wire.ManifestoPedido.decode("MANIFESTO?;q9").pedido().equals("q9"), "MANIFESTO? decode");
        verifica(Wire.InventarioPedido.decode("INVENTARIO?;q9").pedido().equals("q9"), "INVENTARIO? decode");

        var inv = new Wire.Inventario("r3", Wire.SEM_PEDIDO, List.of(id, "b".repeat(64)));
        verifica(Wire.Inventario.decode(inv.encode()).equals(inv), "INVENTARIO com 2 chunks");
        var vazio = new Wire.Inventario("r3", "p2", List.of());
        verifica(Wire.Inventario.decode(vazio.encode()).chunkIds().isEmpty(), "INVENTARIO vazio");
        verifica(lanca(() -> Wire.Inventario.decode("INVENTARIO;r3;p;5;" + id)), "INVENTARIO com n errado é recusado");

        var pp = Wire.PossePedido.decode(new Wire.PossePedido("p5", id, 100, 1024, nonce).encode());
        verifica(pp.inicio() == 100 && pp.comprimento() == 1024 && pp.nonce().length == 12, "POSSE? ida e volta");
        verifica(Wire.Posse.decode(new Wire.Posse("r1", "p5", "ab").encode()).hash().equals("ab"), "POSSE ida e volta");

        verifica(lanca(() -> Wire.Fetch.decode("FETCH;so-um-campo")), "FETCH com poucos campos é recusado");
        verifica(lanca(() -> Wire.Fetch.decode("DELETE;x;y")), "tipo errado é recusado");
        verifica(lanca(() -> Wire.Heartbeat.decode("HB;r1;abc;5;1")), "número inválido é recusado");
        verifica(lanca(() -> Wire.Data.decode("DATA;r;p;c;1;!!!;!!!;!!!")), "Base64 inválido é recusado");
        verifica(Wire.tipo("DATA;x;y").equals("DATA") && Wire.tipo("HB").equals("HB"), "tipo()");

        Wire.validarConfiguracao();
        verifica(Wire.RECONCILIACAO_MS == 5000 && Wire.ESPERA_MANIFESTO_MS == 10000
                && Wire.REPARACOES_POR_RONDA == 20 && Wire.DESAFIOS_POR_CHUNK == 8
                && Wire.DESAFIO_BYTES == 1024, "valores por omissão do enunciado");

        System.out.println(falhas == 0 ? "\nTUDO OK" : "\n" + falhas + " FALHA(S)");
        if (falhas > 0) System.exit(1);
    }
}
