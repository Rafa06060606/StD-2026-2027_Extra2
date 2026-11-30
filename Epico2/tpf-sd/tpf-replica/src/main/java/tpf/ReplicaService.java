package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.*;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Stream;
import java.time.Duration;

public final class ReplicaService implements WebSocket.Listener {

    // ---- parâmetros (iguais aos do líder) ----
    static final long PERIODO_HB_MS = Long.getLong("tpf.hb.periodoMs", 2_000L);
    static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoff.minMs", 1_000L);
    static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoff.maxMs", 30_000L);

    private final String id, url, token;
    private final long quota;
    private final Path pasta, ficheiroEventos;
    private final PrivateKey chavePrivada;
    private final String chavePublicaB64;

    /** Partilhado entre a thread do WebSocket (STORE) e a do heartbeat. */
    private final Object lockEspaco = new Object();
    private long usados;

    private final ScheduledExecutorService agendador =
            Executors.newScheduledThreadPool(2, r -> { Thread t = new Thread(r, "replica"); t.setDaemon(false); return t; });
    private final Object lockEventos = new Object();
    private final StringBuilder fragmento = new StringBuilder();

    private volatile WebSocket ws;
    private volatile ScheduledFuture<?> hb;
    private volatile boolean registada;      // já foi aceite alguma vez (deixa de enviar chave e token)
    private long backoff = BACKOFF_MIN_MS;

    /** Falha introduzida de propósito (experiência 8): -Dtpf.falha.hashErrado=true */
    private final boolean hashErrado = Boolean.getBoolean("tpf.falha.hashErrado");
    /** Experiência 9: -Dtpf.falha.idErrado=outraReplica */
    private final String idErrado = System.getProperty("tpf.falha.idErrado");

    ReplicaService(String id, String url, long quota, String token) throws Exception {
        if (!id.matches("[A-Za-z0-9_-]{1,32}")) throw new IllegalArgumentException("id inválido");
        this.id = id; this.url = url; this.quota = quota; this.token = token;
        this.pasta = Path.of("dados-" + id);
        Files.createDirectories(pasta);
        this.ficheiroEventos = Path.of("eventos-" + id + ".txt");

        KeyPair par = lerOuCriarChaves();
        this.chavePrivada = par.getPrivate();
        this.chavePublicaB64 = Base64.getEncoder().encodeToString(par.getPublic().getEncoded());
        this.usados = calcularUsados();
        this.registada = token == null;      // sem token -> já estava registada
    }

    // ================= chaves =================

    private KeyPair lerOuCriarChaves() throws Exception {
        Path priv = pasta.resolve("chave.priv"), pub = pasta.resolve("chave.pub");
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        if (Files.exists(priv) && Files.exists(pub)) {
            return new KeyPair(
                    kf.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub))),
                    kf.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv))));
        }
        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        escreverPrivado(priv, par.getPrivate().getEncoded());   // PKCS#8
        Files.write(pub, par.getPublic().getEncoded());          // X.509
        return par;
    }

    /** Só o dono pode ler/escrever (POSIX 600; no Windows, ACL só do dono). */
    private static void escreverPrivado(Path p, byte[] dados) throws IOException {
        try {
            Files.createFile(p, java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                    PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException e) {            // Windows
            Files.createFile(p);
            var acl = Files.getFileAttributeView(p, java.nio.file.attribute.AclFileAttributeView.class);
            if (acl != null) {
                var dono = acl.getOwner();
                var entrada = java.nio.file.attribute.AclEntry.newBuilder()
                        .setType(java.nio.file.attribute.AclEntryType.ALLOW)
                        .setPrincipal(dono)
                        .setPermissions(java.nio.file.attribute.AclEntryPermission.values())
                        .build();
                acl.setAcl(List.of(entrada));
            }
        }
        Files.write(p, dados);
    }

    // ================= espaço =================

    private long calcularUsados() throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.filter(f -> f.getFileName().toString().endsWith(".bin"))
                    .mapToLong(f -> f.toFile().length()).sum();
        }
    }

    private List<String> listarChunks() throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.map(f -> f.getFileName().toString())
                    .filter(n -> n.endsWith(".bin"))
                    .map(n -> n.substring(0, n.length() - 4)).sorted().toList();
        }
    }

    // ================= eventos =================

    void evento(String texto) {
        String linha = Instant.now() + " " + texto;
        System.out.println(linha);
        synchronized (lockEventos) {
            try {
                Files.writeString(ficheiroEventos, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) { System.err.println("Não consegui escrever eventos: " + e); }
        }
    }

    // ================= ligação e backoff =================

    private static final HttpClient CLIENTE = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofSeconds(5))
        .build();
    void ligar() {
    evento("A LIGAR " + url);
    CLIENTE.newWebSocketBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .buildAsync(URI.create(url), this)
            .whenComplete((w, erro) -> {
                if (erro != null) {
                    evento("ERRO ligação: " + erro);
                    agendarReligacao();
                }
            });
}

    private void agendarReligacao() {
        long espera;
        synchronized (this) { espera = backoff; backoff = Math.min(backoff * 2, BACKOFF_MAX_MS); }
        evento("RELIGAR " + espera);
        agendador.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
    }

    // ================= WebSocket.Listener =================

    @Override public void onOpen(WebSocket w) {
        this.ws = w;
        synchronized (this) { backoff = BACKOFF_MIN_MS; }      // ligação bem-sucedida
        evento("LIGADO");
        String ola = registada ? "OLA;" + id : "OLA;" + id + ";" + chavePublicaB64 + ";" + token;
        w.sendText(ola, true);
        w.request(1);
    }

    @Override public CompletionStage<?> onText(WebSocket w, CharSequence dados, boolean ultimo) {
        fragmento.append(dados);
        if (ultimo) {
            String msg = fragmento.toString();
            fragmento.setLength(0);
            try { tratar(w, msg); } catch (Exception e) { evento("ERRO ao tratar mensagem: " + e); }
        }
        w.request(1);
        return null;
    }

    @Override public CompletionStage<?> onClose(WebSocket w, int codigo, String motivo) {
        desligado("fechada pelo hub (" + codigo + " " + motivo + ")");
        return null;
    }

    @Override public void onError(WebSocket w, Throwable erro) { desligado("erro: " + erro); }

    private void desligado(String motivo) {
        ScheduledFuture<?> h = hb;
        if (h != null) h.cancel(false);
        evento("DESLIGADO " + motivo);
        agendarReligacao();
    }

    // ================= protocolo =================

    private void tratar(WebSocket w, String msg) throws Exception {
        String[] p = msg.split(";", -1);
        switch (p[0]) {
            case "DESAFIO" -> desafio(w, p[1]);
            case "STORE" -> { if (p.length == 4) store(p[1], p[2], p[3]); else evento("ERRO STORE malformado"); }
            default -> evento("ERRO mensagem desconhecida: " + p[0]);
        }
    }

    private void desafio(WebSocket w, String nonceB64) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(chavePrivada);
        s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        String assinatura = Base64.getEncoder().encodeToString(s.sign());
        w.sendText("PROVA;" + id + ";" + assinatura, true);
        w.sendText("SUB;tpf-r-" + id, true);
        w.sendText("SUB;tpf-ctl", true);
        registada = true;                                      // a partir daqui basta OLA;id
        publicar("INVENTARIO;" + id + ";" + String.join(",", listarChunks()));
        iniciarHeartbeat();
    }

    private void publicar(String mensagem) {
        WebSocket w = ws;
        if (w != null) w.sendText("PUB;tpf-lider;" + mensagem, true);
    }

    private void iniciarHeartbeat() {
        ScheduledFuture<?> antigo = hb;
        if (antigo != null) antigo.cancel(false);
        hb = agendador.scheduleAtFixedRate(() -> {
            try {
                long u; synchronized (lockEspaco) { u = usados; }
                publicar("HB;" + id + ";" + u + ";" + quota);
            } catch (Throwable t) { evento("ERRO HB: " + t); }
        }, 0, PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    // ================= STORE =================

    private void store(String chunkId, String hdrB64, String binB64) throws Exception {
        byte[] bin = Base64.getDecoder().decode(binB64);
        byte[] hdr = Base64.getDecoder().decode(hdrB64);

        // O chunkId vem do líder; nunca o usamos como caminho sem validar (evita ../).
        if (!chunkId.matches("[0-9a-f]{64}")) { evento("ERRO STORE chunkId inválido"); return; }

        Path ficheiroBin = pasta.resolve(chunkId + ".bin"), ficheiroHdr = pasta.resolve(chunkId + ".hdr");
        String sha = sha256Hex(bin);

        synchronized (lockEspaco) {
            if (Files.exists(ficheiroBin)) {                   // já existe: ACK sem reescrever
                evento("STORE " + chunkId + " (já existia)");
                enviarAck(chunkId, sha);
                return;
            }
            if (usados + bin.length > quota) {
                evento("QUOTA " + chunkId + " usados=" + usados + " tamanho=" + bin.length + " quota=" + quota);
                return;
            }
            if (!sha.equals(chunkId)) {
                evento("ERRO STORE " + chunkId + " hash diferente (" + sha + ")");
                return;
            }
            escreverAtomico(ficheiroBin, bin);
            escreverAtomico(ficheiroHdr, hdr);
            usados += bin.length;
        }
        evento("STORE " + chunkId);
        enviarAck(chunkId, sha);                               // só depois de gravado
    }

    private void enviarAck(String chunkId, String sha) {
        String hash = hashErrado ? "0".repeat(64) : sha;       // falha de propósito (exp. 8)
        String quem = idErrado != null ? idErrado : id;        // falha de propósito (exp. 9)
        publicar("ACK;" + quem + ";" + chunkId + ";" + hash);
    }

    private static void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
        Files.write(tmp, dados);
        Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    static String sha256Hex(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    // ================= main =================

    public static void main(String[] args) throws Exception {
    if (args.length < 3) {
        System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
        System.exit(1);
    }
    ReplicaService r = new ReplicaService(args[0], args[1], Long.parseLong(args[2]),
            args.length > 3 ? args[3] : null);
    r.ligar();
    // Mantém o processo vivo: a ligação e o heartbeat correm noutras threads.
    new CountDownLatch(1).await();
}
}
