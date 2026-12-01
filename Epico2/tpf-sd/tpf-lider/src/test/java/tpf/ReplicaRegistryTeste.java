package tpf;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class ReplicaRegistryTeste {

    static void verifica(boolean ok, String msg) {
        if (!ok) throw new AssertionError("FALHOU: " + msg);
        System.out.println("OK: " + msg);
    }

    static EstadoReplica estado(ReplicaRegistry r, String id) {
        return r.vista(id).orElseThrow().estado();
    }

    public static void main(String[] args) throws Exception {
        testeEstados();
        testeReservas();
        testeConcorrencia();
        System.out.println("\nTodos os testes passaram.");
    }

    /** Tempo injetado: não é preciso esperar 10 segundos. */
    static void testeEstados() {
        ReplicaRegistry r = new ReplicaRegistry(null, System.out::println);
        r.onHeartbeat("r1", 0, 1_000_000, 0);

        r.atualizarEstados(Wire.SUSPEITA_MS - 1);
        verifica(estado(r, "r1") == EstadoReplica.VIVA, "VIVA antes de SUSPEITA_MS");

        r.atualizarEstados(Wire.SUSPEITA_MS);
        verifica(estado(r, "r1") == EstadoReplica.SUSPEITA, "SUSPEITA em SUSPEITA_MS");

        r.atualizarEstados(Wire.MORTA_MS);
        verifica(estado(r, "r1") == EstadoReplica.MORTA, "MORTA em MORTA_MS");

        r.onHeartbeat("r1", 0, 1_000_000, Wire.MORTA_MS + 500);
        verifica(estado(r, "r1") == EstadoReplica.VIVA, "novo HB volta a VIVA");
    }

    static void testeReservas() {
        long MB = 1024 * 1024;
        ReplicaRegistry r = new ReplicaRegistry(null, s -> { });
        r.onHeartbeat("r1", 0, 4 * MB, 0);
        r.onHeartbeat("r2", 0, 4 * MB, 0);
        r.onHeartbeat("r3", 0, 4 * MB, 0);
        r.onHeartbeat("r4", 0, 4 * MB, 0);
        r.atualizarEstados(Wire.MORTA_MS);              // todas MORTA
        r.onHeartbeat("r1", 0, 4 * MB, Wire.MORTA_MS);   // só a r1 revive

        List<String> esc = r.reserveAndChoose("c1", 100_000, 3, Set.of());
        verifica(esc.equals(List.of("r1")), "MORTA nunca é escolhida");
        verifica(r.vista("r1").orElseThrow().reservados() == 100_000, "reserva somada");

        r.confirmarReserva("r1", 100_000);
        var v = r.vista("r1").orElseThrow();
        verifica(v.reservados() == 0 && v.usados() == 100_000, "ACK: reservados -> usados");

        r.reserveAndChoose("c2", 100_000, 1, Set.of());
        r.libertar("r1", 100_000);
        verifica(r.vista("r1").orElseThrow().reservados() == 0, "timeout liberta a reserva");

        List<String> semR1 = r.reserveAndChoose("c3", 100_000, 3, Set.of("r1"));
        verifica(semR1.isEmpty(), "exclude é respeitado");
    }

    /** Muitas threads a reservar ao mesmo tempo nunca ultrapassam o espaço livre. */
    static void testeConcorrencia() throws Exception {
        long quota = 1024 * 1024;       // 1 MB
        long tamanho = 100_000;
        ReplicaRegistry r = new ReplicaRegistry(null, s -> { });
        for (int i = 1; i <= 4; i++) r.onHeartbeat("r" + i, 0, quota, 0);

        int nThreads = 16, porThread = 100;
        ExecutorService pool = Executors.newFixedThreadPool(nThreads);
        CountDownLatch arranque = new CountDownLatch(1);
        AtomicInteger totalReservas = new AtomicInteger();
        List<Future<?>> fs = new ArrayList<>();

        for (int t = 0; t < nThreads; t++) {
            final int tid = t;
            fs.add(pool.submit(() -> {
                arranque.await();
                for (int k = 0; k < porThread; k++) {
                    totalReservas.addAndGet(
                            r.reserveAndChoose("chunk-" + tid + "-" + k, tamanho, 3, Set.of()).size());
                }
                return null;
            }));
        }
        arranque.countDown();
        for (Future<?> f : fs) f.get();
        pool.shutdown();

        long maxPorReplica = (quota - Wire.MARGEM_BYTES) / tamanho;
        boolean ok = true;
        long soma = 0;
        for (var v : r.snapshot()) {
            soma += v.reservados();
            System.out.println("  " + v.id() + ": reservados=" + v.reservados() + " livre=" + v.livre());
            if (v.reservados() > quota - Wire.MARGEM_BYTES || v.livre() < Wire.MARGEM_BYTES) ok = false;
        }
        verifica(ok, "nenhuma réplica ultrapassou o espaço livre (máx " + maxPorReplica + " reservas cada)");
        verifica(soma == totalReservas.get() * tamanho, "reservas somadas = reservas devolvidas");
    }
}