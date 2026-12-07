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
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Stream;

public final class ReplicaService implements WebSocket.Listener {

    // ---- parâmetros (iguais aos do líder) ----
    static final long PERIODO_HB_MS = Long.getLong("tpf.hb.periodoMs", 2_000L);
    static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoff.minMs", 1_000L);
    static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoff.maxMs", 30_000L);

    private final String id, url, token;
    private final long quota;
    private final Path pasta, ficheiroEventos, ficheiroManifesto, ficheiroVersaoManifesto;
    private final PrivateKey chavePrivada;
    private final String chavePublicaB64;

    /** Partilhado entre a thread do WebSocket (STORE/DELETE) e a do heartbeat. */
    private final Object lockEspaco = new Object();
    private long usados;

    /** Protege leitura/escrita atómica do manifesto guardado e da sua versão. */
    private final Object lockManifesto = new Object();
    private long versaoManifesto;

    private final ScheduledExecutorService agendador =
            Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r, "replica");
                t.setDaemon(false);
                return t;
            });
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
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.token = token;
        this.pasta = Path.of("dados-" + id);
        Files.createDirectories(pasta);
        this.ficheiroEventos = Path.of("eventos-" + id + ".txt");
        this.ficheiroManifesto = pasta.resolve("manifesto.bin");
        this.ficheiroVersaoManifesto = pasta.resolve("manifesto.versao");

        KeyPair par = lerOuCriarChaves();
        this.chavePrivada = par.getPrivate();
        this.chavePublicaB64 = Base64.getEncoder().encodeToString(par.getPublic().getEncoded());
        Files.writeString(pasta.resolve("quota.txt"), Long.toString(quota), StandardCharsets.UTF_8);   // para o ArquivoCheck
        this.usados = calcularUsados();
        this.versaoManifesto = lerVersaoManifestoInicial();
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
            Files.createFile(p, PosixFilePermissions.asFileAttribute(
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

    // ================= espaço e manifesto =================

    private long calcularUsados() throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.filter(f -> f.getFileName().toString().endsWith(".bin")
                            && !f.getFileName().toString().equals("manifesto.bin"))
                    .mapToLong(f -> f.toFile().length()).sum();
        }
    }

    private List<String> listarChunks() throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.map(f -> f.getFileName().toString())
                    .filter(n -> n.endsWith(".bin") && !n.equals("manifesto.bin"))
                    .map(n -> n.substring(0, n.length() - 4)).sorted().toList();
        }
    }

    private long lerVersaoManifestoInicial() throws IOException {
        if (!Files.exists(ficheiroVersaoManifesto)) return 0L;
        String raw = Files.readString(ficheiroVersaoManifesto, StandardCharsets.UTF_8).trim();
        if (raw.isEmpty()) return 0L;
        return Long.parseLong(raw);
    }

    // ================= eventos =================

    void evento(String texto) {
        String linha = Instant.now() + " " + texto;
        System.out.println(linha);
        synchronized (lockEventos) {
            try {
                Files.writeString(ficheiroEventos, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                System.err.println("Não consegui escrever eventos: " + e);
            }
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
        synchronized (this) {
            espera = backoff;
            backoff = Math.min(backoff * 2, BACKOFF_MAX_MS);
        }
        evento("RELIGAR " + espera);
        agendador.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
    }

    // ================= WebSocket.Listener =================

    @Override
    public void onOpen(WebSocket w) {
        this.ws = w;
        synchronized (this) { backoff = BACKOFF_MIN_MS; }      // ligação bem-sucedida
        evento("LIGADO");
        String ola = registada ? "OLA;" + id : "OLA;" + id + ";" + chavePublicaB64 + ";" + token;
        enviar(w, ola);
        w.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket w, CharSequence dados, boolean ultimo) {
        fragmento.append(dados);
        if (ultimo) {
            String msg = fragmento.toString();
            fragmento.setLength(0);
            try {
                tratar(w, msg);
            } catch (Exception e) {
                evento("ERRO ao tratar mensagem: " + e);
            }
        }
        w.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket w, int codigo, String motivo) {
        desligado("fechada pelo hub (" + codigo + " " + motivo + ")");
        return null;
    }

    @Override
    public void onError(WebSocket w, Throwable erro) {
        desligado("erro: " + erro);
    }

    private void desligado(String motivo) {
        ScheduledFuture<?> h = hb;
        if (h != null) h.cancel(false);
        evento("DESLIGADO " + motivo);
        agendarReligacao();
    }

    // ================= protocolo =================

    private void tratar(WebSocket w, String msg) throws Exception {
        String tipo = Wire.tipo(msg);
        switch (tipo) {
            case "DESAFIO" -> {
                String[] p = msg.split(";", -1);
                if (p.length == 2) desafio(w, p[1]);
                else evento("ERRO DESAFIO malformado");
            }
            case "STORE" -> {
                String[] p = msg.split(";", -1);
                if (p.length == 4) store(p[1], p[2], p[3]);
                else evento("ERRO STORE malformado");
            }
            case "FETCH" -> fetch(Wire.Fetch.decode(msg));
            case "DELETE" -> delete(Wire.Delete.decode(msg));
            case "MANIFESTO" -> manifestoRecebido(Wire.Manifesto.decode(msg));
            case "MANIFESTO?" -> manifestoPedido(Wire.ManifestoPedido.decode(msg));
            case "INVENTARIO?" -> inventarioPedido(Wire.InventarioPedido.decode(msg));
            case "POSSE?" -> possePedido(Wire.PossePedido.decode(msg));
            default -> evento("ERRO mensagem desconhecida: " + tipo);
        }
    }

    private void desafio(WebSocket w, String nonceB64) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(chavePrivada);
        s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        String assinatura = Base64.getEncoder().encodeToString(s.sign());
        enviar(w, "PROVA;" + id + ";" + assinatura);
        enviar(w, "SUB;tpf-r-" + id);
        enviar(w, "SUB;tpf-ctl");
        registada = true;                                      // a partir daqui basta OLA;id
        publicar(new Wire.Inventario(id, Wire.SEM_PEDIDO, listarChunks()).encode());
        iniciarHeartbeat();
    }

    /**
     * O java.net.http.WebSocket só aceita um sendText de cada vez (o seguinte só depois de o
     * anterior terminar). O heartbeat, os ACK e as respostas (DATA, MANIFESTO...) vêm de threads
     * diferentes, por isso todos os envios passam por aqui: um de cada vez e a esperar pelo fim.
     */
    private final Object lockEnvio = new Object();

    private void enviar(WebSocket w, String texto) {
        synchronized (lockEnvio) {
            try {
                w.sendText(texto, true).join();
            } catch (Exception e) {
                evento("ERRO envio: " + e);
            }
        }
    }

    private void publicar(String mensagem) {
        WebSocket w = ws;
        if (w != null) enviar(w, "PUB;tpf-lider;" + mensagem);
    }

    private void iniciarHeartbeat() {
        ScheduledFuture<?> antigo = hb;
        if (antigo != null) antigo.cancel(false);
        hb = agendador.scheduleAtFixedRate(() -> {
            try {
                long u;
                synchronized (lockEspaco) { u = usados; }
                long v;
                synchronized (lockManifesto) { v = versaoManifesto; }
                publicar(new Wire.Heartbeat(id, u, quota, v).encode());
            } catch (Throwable t) {
                evento("ERRO HB: " + t);
            }
        }, 0, PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    // ================= STORE / FETCH / DELETE =================

    private void store(String chunkId, String hdrB64, String binB64) throws Exception {
        byte[] bin = Base64.getDecoder().decode(binB64);
        byte[] hdr = Base64.getDecoder().decode(hdrB64);

        // O chunkId vem do líder; nunca o usamos como caminho sem validar (evita ../).
        if (!chunkId.matches("[0-9a-f]{64}")) {
            evento("ERRO STORE chunkId inválido");
            return;
        }

        Path ficheiroBin = pasta.resolve(chunkId + ".bin"), ficheiroHdr = pasta.resolve(chunkId + ".hdr");
        String sha = sha256Hex(bin);

        // FALHA 3 (ensaio): ACK ANTES de gravar, e uma pausa para dar tempo a matar o processo.
        boolean ackAntes = Wire.FALHA_ACK_ANTES && sha.equals(chunkId) && !Files.exists(ficheiroBin);
        if (ackAntes) {
            evento("FALHA ACK enviado ANTES de gravar " + chunkId);
            enviarAck(chunkId, sha);
            try { Thread.sleep(Wire.FALHA_ACK_ANTES_ATRASO_MS); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
        }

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
        if (!ackAntes) enviarAck(chunkId, sha);                // só depois de gravado (salvo a falha 3)
    }

    private void fetch(Wire.Fetch pedido) throws IOException {
        String chunkId = pedido.chunkId();
        if (!chunkId.matches("[0-9a-f]{64}")) return;

        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        if (!Files.exists(bin) || !Files.exists(hdr)) {
            // Se o chunk não existir, a réplica não responde.
            return;
        }

        byte[] dados = Files.readAllBytes(bin);
        String[] camposHdr = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (camposHdr.length != 3) {
            evento("ERRO FETCH cabeçalho inválido em " + chunkId);
            return;
        }
        int versaoChave = Integer.parseInt(camposHdr[0]);
        byte[] salt = Base64.getDecoder().decode(camposHdr[1]);
        byte[] nonce = Base64.getDecoder().decode(camposHdr[2]);

        // A réplica não verifica nem corrige o conteúdo: devolve o que tem no disco.
        publicar(new Wire.Data(id, pedido.pedido(), chunkId, versaoChave, salt, nonce, dados).encode());
        evento("FETCH " + chunkId + " pedido=" + pedido.pedido());
    }

    private void delete(Wire.Delete msg) throws IOException {
        String chunkId = msg.chunkId();
        if (!chunkId.matches("[0-9a-f]{64}")) {
            evento("ERRO DELETE chunkId inválido");
            return;
        }

        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        long apagados = 0;

        synchronized (lockEspaco) {
            if (Files.exists(bin)) {
                apagados = Files.size(bin);
                Files.deleteIfExists(bin);
            }
            Files.deleteIfExists(hdr);
            if (apagados > 0) {
                usados = Math.max(0L, usados - apagados);
            }
        }
        if (apagados > 0) {
            evento("REMOVIDO " + chunkId + " bytes=" + apagados);
        }
    }

    // ================= MANIFESTO e INVENTARIO =================

    private void manifestoRecebido(Wire.Manifesto m) throws IOException {
        synchronized (lockManifesto) {
            if (m.versao() <= versaoManifesto) {
                evento("MANIFESTO ignorado v" + m.versao() + " (atual v" + versaoManifesto + ")");
                return;
            }
            // Guarda o manifesto cifrado de forma atómica em manifesto.bin.
            escreverAtomico(ficheiroManifesto, m.dados());
            // Guarda também os metadados do manifesto num ficheiro auxiliar atómico para MANIFESTO?.
            String meta = m.versao() + ";" + m.chunkId() + ";" + m.versaoChave() + ";"
                    + Base64.getEncoder().encodeToString(m.salt()) + ";"
                    + Base64.getEncoder().encodeToString(m.nonce());
            escreverAtomico(pasta.resolve("manifesto.meta"), meta.getBytes(StandardCharsets.UTF_8));
            escreverAtomico(ficheiroVersaoManifesto, Long.toString(m.versao()).getBytes(StandardCharsets.UTF_8));
            versaoManifesto = m.versao();
        }
        evento("MANIFESTO v" + m.versao() + " chunk=" + m.chunkId());
    }

    private void manifestoPedido(Wire.ManifestoPedido p) throws IOException {
        synchronized (lockManifesto) {
            if (versaoManifesto <= 0 || !Files.exists(ficheiroManifesto)) return;
            Path metaPath = pasta.resolve("manifesto.meta");
            if (!Files.exists(metaPath)) return;
            String[] campos = Files.readString(metaPath, StandardCharsets.UTF_8).trim().split(";", -1);
            if (campos.length != 5) return;
            long versao = Long.parseLong(campos[0]);
            String chunkId = campos[1];
            int versaoChave = Integer.parseInt(campos[2]);
            byte[] salt = Base64.getDecoder().decode(campos[3]);
            byte[] nonce = Base64.getDecoder().decode(campos[4]);
            byte[] dados = Files.readAllBytes(ficheiroManifesto);
            publicar(new Wire.Manifesto(versao, chunkId, versaoChave, salt, nonce, dados).encode());
        }
    }

    private void inventarioPedido(Wire.InventarioPedido p) throws IOException {
        publicar(new Wire.Inventario(id, p.pedido(), listarChunks()).encode());
    }

    // ================= POSSE =================

    private void possePedido(Wire.PossePedido p) throws Exception {
        String chunkId = p.chunkId();
        if (!chunkId.matches("[0-9a-f]{64}")) return;
        Path bin = pasta.resolve(chunkId + ".bin");
        if (!Files.exists(bin)) return;

        long tamanhoFicheiro = Files.size(bin);
        if (p.inicio() < 0 || p.comprimento() < 0 || p.inicio() + p.comprimento() > tamanhoFicheiro) {
            evento("POSSE_FORA_LIMITES " + chunkId + " inicio=" + p.inicio() + " comp=" + p.comprimento());
            return;
        }

        byte[] todos = Files.readAllBytes(bin);
        byte[] fatia = Arrays.copyOfRange(todos, (int) p.inicio(), (int) (p.inicio() + p.comprimento()));
        byte[] entrada = new byte[p.nonce().length + fatia.length];
        System.arraycopy(p.nonce(), 0, entrada, 0, p.nonce().length);
        System.arraycopy(fatia, 0, entrada, p.nonce().length, fatia.length);

        String hash = sha256Hex(entrada);
        publicar(new Wire.Posse(id, p.pedido(), hash).encode());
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