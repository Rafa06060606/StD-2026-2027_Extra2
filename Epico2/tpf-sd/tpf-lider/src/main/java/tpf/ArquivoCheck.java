package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

/**
 * Auditor offline do arquivo (E2-04). Só LÊ ficheiros; corre com o sistema parado.
 *
 *   java -cp target/classes tpf.ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt]
 *
 * pastaLider  = a pasta "dados" do líder (catalogo.txt, registos.log, eventos-lider.txt, eventos-sistema.txt)
 * pastaReplica = cada pasta "dados-&lt;id&gt;" de uma réplica
 * falhas.txt  = linhas "&lt;replica&gt;;&lt;instante&gt;" (epoch ms ou ISO-8601) com o momento em que se matou/suspendeu a réplica
 *
 * Secções: 1 Durabilidade, 2 Replicação final, 3 Ocupação, 4 Reparações, 5 Zero-knowledge, 6 Integridade.
 */
public final class ArquivoCheck {

    record Selado(String chunkId, long de, long ate) {}
    record Ev(long ms, String texto) {}
    record Falha(String replica, long ms) {}

    static final int JANELA = 9;   // "texto > 8 caracteres"

    public static void main(String[] args) throws Exception {
        System.setOut(new java.io.PrintStream(new java.io.FileOutputStream(java.io.FileDescriptor.out), true, StandardCharsets.UTF_8));
        List<String> pos = new ArrayList<>(Arrays.asList(args));
        Path falhasTxt = null;
        if (!pos.isEmpty() && pos.get(pos.size() - 1).endsWith(".txt")) falhasTxt = Path.of(pos.remove(pos.size() - 1));
        if (pos.size() < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        Path lider = Path.of(pos.get(0));
        Map<String, Path> replicas = new TreeMap<>();
        for (int i = 1; i < pos.size(); i++) {
            Path p = Path.of(pos.get(i));
            String nome = p.toAbsolutePath().normalize().getFileName().toString();
            replicas.put(nome.startsWith("dados-") ? nome.substring(6) : nome, p);
        }

        // ---------- carregar ----------
        // Lê eventos-sistema*.txt e eventos-lider*.txt: antes de apagar o disco do líder, copia-os
        // (ex.: eventos-sistema.antes.txt) para a mesma pasta e o auditor junta-os por ordem de tempo.
        List<Ev> sistema = new ArrayList<>();
        try (Stream<Path> s = Files.list(lider)) {
            for (Path p : s.toList()) {
                String n = p.getFileName().toString();
                if (n.startsWith("eventos-sistema") && n.endsWith(".txt")) sistema.addAll(lerEventosSistema(p));
            }
        }
        sistema.sort(Comparator.comparingLong(Ev::ms));
        Set<Long> lsnAceites = new TreeSet<>();
        Map<Long, Long> instanteLsn = new HashMap<>();
        List<Selado> selados = new ArrayList<>();
        try (Stream<Path> s = Files.list(lider)) {
            for (Path p : s.toList()) {
                String n = p.getFileName().toString();
                if (n.startsWith("eventos-lider") && n.endsWith(".txt")) lerEventosLider(p, lsnAceites, instanteLsn, selados);
            }
        }
        List<String> ficheirosLog = new ArrayList<>();
        Set<Long> lsnFinal = new TreeSet<>();
        List<String[]> camposRegistos = new ArrayList<>();   // texto, autor, canal decodificados (de todos os logs)
        lerLog(lider.resolve("registos.log"), lsnFinal, camposRegistos, true);
        try (Stream<Path> s = Files.list(lider)) {
            for (Path p : s.filter(f -> f.getFileName().toString().startsWith("registos.log.bak-")).toList()) {
                lerLog(p, lsnAceites, camposRegistos, false);
                ficheirosLog.add(p.getFileName().toString());
            }
        }
        lsnAceites.addAll(lsnFinal);

        Set<String> duraveis = new HashSet<>();
        for (Ev e : sistema) if (e.texto().startsWith("DURAVEL ")) duraveis.add(e.texto().substring(8).trim());
        Map<String, String> estadoCatalogo = new HashMap<>();
        Map<String, List<String>> copiasCatalogo = new LinkedHashMap<>();
        lerCatalogo(lider.resolve("catalogo.txt"), estadoCatalogo, copiasCatalogo);
        for (var en : estadoCatalogo.entrySet()) if (en.getValue().equals("DURAVEL")) duraveis.add(en.getKey());
        // Intervalos de LSN também vêm do catálogo (útil quando o disco do líder foi apagado e recuperado).
        Set<String> jaSelados = new HashSet<>();
        for (Selado s : selados) jaSelados.add(s.chunkId());
        for (String l : Files.exists(lider.resolve("catalogo.txt")) ? Files.readAllLines(lider.resolve("catalogo.txt")) : List.<String>of()) {
            String[] p = l.split(";", -1);
            if (p.length == 6 && !jaSelados.contains(p[0])) {
                try { selados.add(new Selado(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]))); } catch (NumberFormatException ignorar) { }
            }
        }

        // cópias físicas válidas: replica -> chunks com .bin cujo SHA-256 == nome
        Map<String, Set<String>> validas = new TreeMap<>();
        Map<String, Set<String>> corrompidas = new TreeMap<>();
        Map<String, Long> bytes = new TreeMap<>();
        for (var r : replicas.entrySet()) {
            Set<String> ok = new TreeSet<>(), mau = new TreeSet<>();
            long total = 0;
            try (Stream<Path> s = Files.list(r.getValue())) {
                for (Path f : s.toList()) {
                    String n = f.getFileName().toString();
                    if (!n.endsWith(".bin") || n.equals("manifesto.bin")) continue;
                    total += Files.size(f);
                    String id = n.substring(0, n.length() - 4);
                    if (sha256(Files.readAllBytes(f)).equals(id)) ok.add(id); else mau.add(id);
                }
            }
            validas.put(r.getKey(), ok); corrompidas.put(r.getKey(), mau); bytes.put(r.getKey(), total);
        }
        Map<String, Integer> nCopias = new TreeMap<>();     // chunk -> nº de cópias válidas
        for (var v : validas.values()) for (String c : v) nCopias.merge(c, 1, Integer::sum);

        int r = Wire.r();
        System.out.println("=== ArquivoCheck: líder=" + lider + " réplicas=" + replicas.keySet() + " R=" + r + " ===");
        if (!ficheirosLog.isEmpty()) System.out.println("(a usar também cópias de segurança: " + ficheirosLog + ")");

        // ---------- 1. Durabilidade ----------
        System.out.println("\n[1] DURABILIDADE");
        long nuncaSelado = 0, seladoSemDuravel = 0, duravelOk = 0, duravelPerdido = 0;
        List<Long> perdidos = new ArrayList<>();
        for (long lsn : lsnAceites) {
            Selado s = seladoDe(selados, lsn);
            if (s == null) { nuncaSelado++; continue; }
            if (!duraveis.contains(s.chunkId())) { seladoSemDuravel++; continue; }
            if (nCopias.getOrDefault(s.chunkId(), 0) > 0) duravelOk++;
            else { duravelPerdido++; perdidos.add(lsn); }
        }
        System.out.println("  registos aceites (LSN distintos): " + lsnAceites.size());
        System.out.println("  presentes no registos.log final:  " + lsnFinal.size());
        List<Long> ausentes = new ArrayList<>();
        for (long lsn : lsnAceites) if (!lsnFinal.contains(lsn)) ausentes.add(lsn);
        System.out.println("  aceites mas AUSENTES do registos.log final: " + ausentes.size()
                + (ausentes.isEmpty() ? "" : "  LSN " + resumo(ausentes)));
        System.out.println("  nunca selados (janela aberta):     " + nuncaSelado + "   <- perda admissível: ainda não replicados");
        System.out.println("  selados sem DURAVEL:               " + seladoSemDuravel + "   <- perda admissível: ACKs insuficientes");
        System.out.println("  DURAVEIS com cópia recuperável:    " + duravelOk);
        System.out.println("  DURAVEIS PERDIDOS (sem nenhuma cópia válida): " + duravelPerdido
                + (perdidos.isEmpty() ? "" : "  LSN " + resumo(perdidos)));
        // chunks duráveis sem qualquer cópia (visão por chunk)
        List<String> chunksPerdidos = new ArrayList<>();
        for (String c : duraveis) if (nCopias.getOrDefault(c, 0) == 0) chunksPerdidos.add(c.substring(0, Math.min(10, c.length())));
        if (!chunksPerdidos.isEmpty()) System.out.println("  chunks duráveis sem cópia: " + chunksPerdidos);

        // ---------- 2. Replicação final ----------
        System.out.println("\n[2] REPLICAÇÃO FINAL (cópias fisicamente válidas por chunk do catálogo)");
        int menor = 0, igual = 0, maior = 0, semCopia = 0, catalogoMente = 0;
        for (var en : copiasCatalogo.entrySet()) {
            int n = nCopias.getOrDefault(en.getKey(), 0);
            if (n < r) menor++; else if (n == r) igual++; else maior++;
            if (n == 0) semCopia++;
            Set<String> fis = new TreeSet<>();
            for (var v : validas.entrySet()) if (v.getValue().contains(en.getKey())) fis.add(v.getKey());
            if (!fis.equals(new TreeSet<>(en.getValue()))) catalogoMente++;
        }
        System.out.println("  chunks no catálogo: " + copiasCatalogo.size());
        System.out.println("  com <R cópias: " + menor + "   ==R: " + igual + "   >R: " + maior + "   (sem nenhuma: " + semCopia + ")");
        System.out.println("  chunks em que o catálogo difere das cópias físicas: " + catalogoMente
                + (catalogoMente > 0 ? "   (normal se o sistema foi parado a meio de uma reparação ou com réplicas MORTA no catálogo)" : ""));
        int orfaos = 0;
        for (String c : nCopias.keySet()) if (!copiasCatalogo.containsKey(c)) orfaos++;
        System.out.println("  chunks nas réplicas que o catálogo desconhece: " + orfaos);

        // ---------- 3. Ocupação ----------
        System.out.println("\n[3] OCUPAÇÃO");
        List<Double> pct = new ArrayList<>();
        for (var rep : replicas.entrySet()) {
            long quota = lerQuota(rep.getValue());
            long b = bytes.get(rep.getKey());
            double p = quota > 0 ? 100.0 * b / quota : Double.NaN;
            if (!Double.isNaN(p)) pct.add(p);
            System.out.printf("  %-4s %10d bytes  %3d chunks  quota=%s  ocupação=%s%n", rep.getKey(), b,
                    validas.get(rep.getKey()).size() + corrompidas.get(rep.getKey()).size(),
                    quota > 0 ? Long.toString(quota) : "?", Double.isNaN(p) ? "?" : String.format("%.2f%%", p));
            if (quota > 0 && b > quota) System.out.println("       ^^^ EXCEDE A QUOTA em " + (b - quota) + " bytes: a reserva de espaço falhou");
        }
        if (pct.size() > 1) {
            double media = pct.stream().mapToDouble(x -> x).average().orElse(0);
            double var = pct.stream().mapToDouble(x -> (x - media) * (x - media)).sum() / pct.size();
            System.out.printf("  ocupação média=%.2f%%  desvio-padrão=%.2f pontos percentuais%n", media, Math.sqrt(var));
        } else {
            System.out.println("  (sem quotas legíveis: faltam os quota.txt das réplicas)");
        }

        // ---------- 4. Reparações ----------
        System.out.println("\n[4] REPARAÇÕES");
        List<Falha> falhas = falhasTxt != null ? lerFalhas(falhasTxt) : List.of();
        if (falhas.isEmpty()) System.out.println("  (sem falhas.txt: nada a medir)");
        for (Falha f : falhas) {
            long morta = -1, primeira = -1, ultimaAck = -1;
            Set<String> chunksRep = new LinkedHashSet<>();
            for (Ev e : sistema) {
                if (e.ms() < f.ms()) continue;
                if (morta < 0 && e.texto().startsWith("ESTADO " + f.replica() + " ") && e.texto().endsWith("-> MORTA")) morta = e.ms();
            }
            long regresso = -1;                                  // 1.º REGRESSO da réplica depois da MORTA
            if (morta >= 0) {
                for (Ev e : sistema) {
                    if (e.ms() > morta && e.texto().equals("REGRESSO " + f.replica())) { regresso = e.ms(); break; }
                }
                long fim = regresso >= 0 ? regresso : Long.MAX_VALUE;   // reparações só até a réplica voltar
                for (Ev e : sistema) {
                    if (e.ms() < morta || e.ms() > fim) continue;
                    if (e.texto().startsWith("REPARACAO;")) {
                        String[] p = e.texto().split(";");
                        if (p.length >= 4) {
                            if (primeira < 0) primeira = e.ms();
                            chunksRep.add(p[1] + ">" + p[3]);
                        }
                    }
                }
                for (Ev e : sistema) {
                    if (e.ms() < morta || e.ms() > fim + 30_000 || !e.texto().startsWith("ACK ")) continue;
                    String[] p = e.texto().split(" ");
                    if (p.length >= 3 && chunksRep.contains(p[1] + ">" + p[2])) ultimaAck = e.ms();
                }
            }
            long removidos = 0;
            if (regresso >= 0) {                                 // excesso removido logo após o regresso (até 120 s)
                long limite = regresso + 120_000;                  // ... ou até à falha seguinte (para não contar o excesso de outra réplica)
                for (Falha g : falhas) if (g.ms() > regresso && g.ms() < limite) limite = g.ms();
                for (Ev e : sistema) if (e.ms() >= regresso && e.ms() <= limite && e.texto().startsWith("REMOVIDO ")) removidos++;
            }
            System.out.println("  falha em " + f.replica() + " @ " + Instant.ofEpochMilli(f.ms()));
            if (morta < 0) { System.out.println("    sem transição para MORTA depois deste instante (réplica voltou a tempo ou falha não registada)"); continue; }
            System.out.println("    deteção (falha -> MORTA):        " + (morta - f.ms()) + " ms");
            System.out.println("    regresso da réplica:              " + (regresso >= 0 ? (regresso - f.ms()) + " ms após a falha; excesso REMOVIDO depois do regresso (até 120 s ou à falha seguinte): " + removidos : "não regressou"));
            if (primeira < 0) System.out.println("    nenhuma reparação registada (chunks que estavam nessa réplica?)");
            else {
                System.out.println("    1.ª reparação após a MORTA:       " + (primeira - morta) + " ms");
                System.out.println("    chunks reparados:                 " + chunksRep.size());
                if (ultimaAck >= 0) System.out.println("    reparação concluída (último ACK): " + (ultimaAck - f.ms()) + " ms após a falha (duração da reparação: " + (ultimaAck - primeira) + " ms)");
                else System.out.println("    nenhum ACK de reparação registado");
            }
        }

        // ---------- 5. Zero-knowledge ----------
        System.out.println("\n[5] ZERO-KNOWLEDGE (janelas de " + JANELA + " bytes dos registos, procuradas nos ficheiros das réplicas)");
        Set<String> janelas = new HashSet<>();
        for (String[] c : camposRegistos) for (String campo : c) addJanelas(janelas, campo);
        long ocorrencias = 0; int ficheirosVistos = 0;
        List<String> onde = new ArrayList<>();
        Map<String, List<String>> noncesVistos = new HashMap<>();
        for (var rep : replicas.entrySet()) {
            try (Stream<Path> s = Files.list(rep.getValue())) {
                for (Path f : s.sorted().toList()) {
                    String n = f.getFileName().toString();
                    if (n.startsWith("chave.") || n.equals("quota.txt")) continue;   // chaves da réplica: não são dados do arquivo
                    byte[] b = Files.readAllBytes(f);
                    ficheirosVistos++;
                    long k = contar(b, janelas);
                    if (k > 0) { ocorrencias += k; onde.add(rep.getKey() + "/" + n + " (" + k + ")"); }
                    if (n.endsWith(".hdr")) {
                        String[] h = new String(b, StandardCharsets.UTF_8).trim().split(";", -1);
                        if (h.length >= 3) noncesVistos.computeIfAbsent(h[2], x -> new ArrayList<>()).add(n.substring(0, Math.min(10, n.length())));
                    }
                }
            }
        }
        System.out.println("  textos distintos analisados: " + camposRegistos.size() + "   janelas: " + janelas.size()
                + "   ficheiros de réplica lidos: " + ficheirosVistos);
        System.out.println("  OCORRÊNCIAS DE TEXTO EM CLARO: " + ocorrencias + (onde.isEmpty() ? "" : "  em " + onde));
        long nonceRepetido = noncesVistos.values().stream().filter(l -> new HashSet<>(l).size() > 1).count();
        long hdrTotal = noncesVistos.values().stream().mapToLong(List::size).sum();
        System.out.println("  verificação extra: nonces repetidos entre chunks distintos = " + nonceRepetido
                + " (em " + hdrTotal + " .hdr)" + (nonceRepetido > 0 ? "   <- REUTILIZAR NONCE QUEBRA O AES-GCM" : ""));

        // ---------- 6. Integridade ----------
        System.out.println("\n[6] INTEGRIDADE (eventos do líder + verificação física)");
        Map<String, Integer> integ = new TreeMap<>(), posse = new TreeMap<>(), falta = new TreeMap<>();
        for (String rep : replicas.keySet()) { integ.put(rep, 0); posse.put(rep, 0); falta.put(rep, 0); }
        for (Ev e : sistema) {
            String[] p = e.texto().split(";");
            if (p.length >= 3 && e.texto().startsWith("INTEGRIDADE;")) integ.merge(p[2], 1, Integer::sum);
            else if (p.length >= 3 && e.texto().startsWith("POSSE_FALHOU;")) posse.merge(p[2], 1, Integer::sum);
            else if (p.length >= 3 && e.texto().startsWith("COPIA_EM_FALTA;")) falta.merge(p[2], 1, Integer::sum);
        }
        for (String rep : replicas.keySet()) {
            System.out.printf("  %-4s INTEGRIDADE=%d  POSSE_FALHOU=%d  COPIA_EM_FALTA=%d  .bin corrompidos agora=%d%n",
                    rep, integ.get(rep), posse.get(rep), falta.get(rep), corrompidas.get(rep).size());
        }

        // ---------- resumo ----------
        System.out.println("\n=== RESUMO ===");
        System.out.println("registos DURÁVEIS perdidos: " + duravelPerdido + "   |   ocorrências de texto em claro: " + ocorrencias);
        boolean ok = duravelPerdido == 0 && ocorrencias == 0;
        System.out.println(ok ? "RESULTADO: OK" : "RESULTADO: FALHOU");
        System.exit(ok ? 0 : 1);
    }

    // ================= leitura =================

    static List<Ev> lerEventosSistema(Path f) throws IOException {
        List<Ev> out = new ArrayList<>();
        if (!Files.exists(f)) return out;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            int i = l.indexOf(';');
            if (i < 0) continue;
            try { out.add(new Ev(Long.parseLong(l.substring(0, i).trim()), l.substring(i + 1).trim())); }
            catch (NumberFormatException ignorar) { }
        }
        return out;
    }

    static void lerEventosLider(Path f, Set<Long> lsns, Map<Long, Long> inst, List<Selado> selados) throws IOException {
        if (!Files.exists(f)) return;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            String[] p = l.split(";");
            if (p.length < 3) continue;
            try {
                if (p[1].equals("REGISTO")) {
                    long lsn = Long.parseLong(p[2].substring(p[2].indexOf('=') + 1));
                    lsns.add(lsn); inst.put(lsn, Long.parseLong(p[0]));
                } else if (p[1].equals("SELADO") && p.length >= 5) {
                    selados.add(new Selado(valor(p[2]), Long.parseLong(valor(p[3])), Long.parseLong(valor(p[4]))));
                }
            } catch (RuntimeException ignorar) { }
        }
    }

    static String valor(String kv) { return kv.substring(kv.indexOf('=') + 1); }

    static void lerLog(Path f, Set<Long> lsns, List<String[]> campos, boolean final_) throws IOException {
        if (!Files.exists(f)) return;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (l.isBlank()) continue;
            String[] p = l.split(";", -1);
            if (p.length != 5) continue;
            try {
                lsns.add(Long.parseLong(p[0]));
                campos.add(new String[]{dec(p[4]), dec(p[2]), dec(p[3])});
            } catch (RuntimeException ignorar) { }
        }
    }

    static String dec(String b64) { return new String(Base64.getDecoder().decode(b64), StandardCharsets.UTF_8); }

    static void lerCatalogo(Path f, Map<String, String> estado, Map<String, List<String>> copias) throws IOException {
        if (!Files.exists(f)) return;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            String[] p = l.split(";", -1);
            if (p.length != 6) continue;
            estado.put(p[0], p[5]);
            copias.put(p[0], p[4].isEmpty() ? List.of() : List.of(p[4].split(",")));
        }
    }

    static long lerQuota(Path pasta) {
        try { return Long.parseLong(Files.readString(pasta.resolve("quota.txt")).trim()); }
        catch (Exception e) { return -1; }
    }

    static List<Falha> lerFalhas(Path f) throws IOException {
        List<Falha> out = new ArrayList<>();
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (l.isBlank() || l.startsWith("#")) continue;
            String[] p = l.split(";", 2);
            if (p.length != 2) continue;
            String t = p[1].trim();
            long ms = t.matches("\\d+") ? Long.parseLong(t) : Instant.parse(t).toEpochMilli();
            out.add(new Falha(p[0].trim(), ms));
        }
        return out;
    }

    // ================= auxiliares =================

    static Selado seladoDe(List<Selado> l, long lsn) {
        for (Selado s : l) if (lsn >= s.de() && lsn <= s.ate()) return s;
        return null;
    }

    static String sha256(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    static String resumo(List<Long> l) {
        return l.size() <= 10 ? l.toString() : l.subList(0, 10) + "... (+" + (l.size() - 10) + ")";
    }

    /** Todas as janelas de 9 bytes (UTF-8) do texto; textos com ≤ 8 caracteres não contam. */
    static void addJanelas(Set<String> out, String texto) {
        if (texto == null || texto.length() < JANELA) return;
        byte[] b = texto.getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i + JANELA <= b.length; i++) out.add(new String(b, i, JANELA, StandardCharsets.ISO_8859_1));
    }

    static long contar(byte[] dados, Set<String> janelas) {
        long n = 0;
        for (int i = 0; i + JANELA <= dados.length; i++) {
            if (janelas.contains(new String(dados, i, JANELA, StandardCharsets.ISO_8859_1))) n++;
        }
        return n;
    }
}