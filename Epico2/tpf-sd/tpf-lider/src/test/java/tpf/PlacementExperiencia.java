package tpf;

import java.util.*;

public class PlacementExperiencia {
    public static void main(String[] args) {
        long MB = 1024 * 1024;
        List<Placement.Candidata> vivas = List.of(
                new Placement.Candidata("r1", 8 * MB),
                new Placement.Candidata("r2", 2 * MB),
                new Placement.Candidata("r3", 4 * MB),
                new Placement.Candidata("r4", 6 * MB));

        int N = 10_000;
        for (double alfa : new double[]{0.0, 1.0, 2.0}) {
            Map<String, Integer> primeiras = new TreeMap<>();
            for (int i = 0; i < N; i++) {
                List<String> esc = Placement.choose("chunk-" + i, 65_536, 1, vivas, Set.of(), alfa);
                primeiras.merge(esc.get(0), 1, Integer::sum);
            }
            System.out.println("alfa=" + alfa);
            primeiras.forEach((id, n) ->
                    System.out.printf("  %s: %.1f%%%n", id, 100.0 * n / N));
        }
    }
}