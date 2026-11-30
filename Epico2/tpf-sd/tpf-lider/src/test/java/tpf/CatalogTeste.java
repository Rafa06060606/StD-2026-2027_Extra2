package tpf;

import java.nio.file.*;
import java.util.List;

public class CatalogTeste {
    static void verifica(boolean ok, String msg) {
        if (!ok) throw new AssertionError("FALHOU: " + msg);
        System.out.println("OK: " + msg);
    }

    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("catalogo-teste");
        Path f = dir.resolve("catalogo.txt");

        Catalog c = new Catalog(f, System.out::println);
        c.adicionar("c1", 1, 10, 4096);
        verifica(c.obter("c1").orElseThrow().estado() == EstadoChunk.SELADO, "entra como SELADO");
        verifica(c.subreplicados() == 1, "0/3 cópias conta como subreplicado");

        var r1 = c.confirmar("c1", "r1");
        verifica(r1.novaCopia() && !r1.tornouDuravel(), "1 ACK: continua SELADO");
        verifica(!c.confirmar("c1", "r1").novaCopia(), "ACK repetido não duplica a cópia");

        var r2 = c.confirmar("c1", "r3");
        verifica(r2.tornouDuravel(), "2 ACK: DURAVEL (R=" + Wire.r() + ")");
        verifica(c.subreplicados() == 1, "DURAVEL e subreplicado (2/3)");

        c.confirmar("c1", "r2");
        verifica(c.subreplicados() == 0, "3 cópias: já não é subreplicado");

        // Reinício do líder: volta a carregar do ficheiro
        Catalog c2 = new Catalog(f, s -> { });
        verifica(c2.copias("c1").equals(List.of("r1", "r3", "r2")), "cópias sobrevivem ao reinício");
        verifica(c2.obter("c1").orElseThrow().estado() == EstadoChunk.DURAVEL, "estado sobrevive");
        verifica(c2.chunksNa("r3") == 1, "chunksNa conta corretamente");

        System.out.println("\nConteúdo do ficheiro:\n" + Files.readString(f));
        System.out.println("Todos os testes passaram.");
    }
}