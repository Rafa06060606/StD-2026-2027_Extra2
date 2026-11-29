package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Hub pub/sub sobre WebSocket. Corre no mesmo processo do LeaderBot.
 * Threads: as callbacks (onOpen/onMessage/onClose) correm nas threads de trabalho do
 * Java-WebSocket (as mensagens de uma mesma ligação são tratadas por ordem);
 * gerarToken/publish/revogar são chamados pelo JDA e pelos temporizadores.
 * Sincronização: mapas concorrentes + lock próprio para replicas.txt.
 */
public final class PubSubHub extends WebSocketServer {

    private enum Fase { NOVA, DESAFIADA, AUTENTICADA }

    private static final class Sessao {
        volatile Fase fase = Fase.NOVA;
        String id, nonceB64, chaveB64, token;
        PublicKey chave;
        boolean primeiroRegisto;
    }

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,32}");
    private static final SecureRandom RNG = new SecureRandom();

    /** topico -> ligações subscritas */
    final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    /** token -> instante de criação (só em memória) */
    final Map<String, Long> tokens = new ConcurrentHashMap<>();

    private final Map<WebSocket, Sessao> sessoes = new ConcurrentHashMap<>();
    private final Map<String, WebSocket> ligacoes = new ConcurrentHashMap<>();

    private final Object lockFicheiro = new Object();
    private final Map<String, String> registadas = new HashMap<>(); // id -> chavePublicaB64
    private final Path replicasTxt;

    private final Consumer<String> eventos;
    /** (idAutenticado, mensagem depois de "PUB;tpf-lider;") */
    private final BiConsumer<String, String> ouvinteLider;

    public PubSubHub(int porto, Path replicasTxt, Consumer<String> eventos,
                     BiConsumer<String, String> ouvinteLider) throws IOException {
        super(new InetSocketAddress(porto));
        setReuseAddr(true);
        this.replicasTxt = replicasTxt;
        this.eventos = eventos;
        this.ouvinteLider = ouvinteLider;
        carregarReplicas();
    }

    // ================= tokens =================

    public String gerarToken() { return gerarTokenCom(System.currentTimeMillis()); }

    /** Visível ao pacote para os testes (token já expirado). */
    String gerarTokenCom(long criadoEm) {
        byte[] b = new byte[24];
        RNG.nextBytes(b);
        String t = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        tokens.put(t, criadoEm);
        long agora = System.currentTimeMillis();
        tokens.values().removeIf(c -> agora - c >= Wire.TOKEN_VALIDADE_MS);
        return t;
    }

    private boolean tokenValido(Long criadoEm) {
        return criadoEm != null && System.currentTimeMillis() - criadoEm < Wire.TOKEN_VALIDADE_MS;
    }

    // ================= ciclo de vida =================

    @Override public void onStart() { eventos.accept("HUB a escutar na porta " + getPort()); }

    @Override public void onOpen(WebSocket conn, ClientHandshake h) {
        sessoes.put(conn, new Sessao());
    }

    @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        Sessao s = sessoes.remove(conn);
        for (Set<WebSocket> set : subscricoes.values()) set.remove(conn);
        if (s != null && s.id != null && s.fase == Fase.AUTENTICADA) {
            ligacoes.remove(s.id, conn);
            eventos.accept("DESLIGADA " + s.id);
        }
    }

    @Override public void onError(WebSocket conn, Exception ex) {
        eventos.accept("ERRO hub: " + ex);
    }

    @Override public void onMessage(WebSocket conn, ByteBuffer b) {
        violar(conn, "mensagem binária não permitida");
    }

    // ================= protocolo =================

    @Override public void onMessage(WebSocket conn, String msg) {
        Sessao s = sessoes.get(conn);
        if (s == null) { conn.close(); return; }
        try {
            String[] p = msg.split(";", -1);
            switch (p[0]) {
                case "OLA" -> ola(conn, s, p);
                case "PROVA" -> prova(conn, s, p);
                case "SUB" -> sub(conn, s, p);
                case "PUB" -> pub(conn, s, msg.split(";", 3)); // a mensagem pode ter ';'
                default -> violar(conn, "mensagem desconhecida");
            }
        } catch (Exception e) {
            violar(conn, "erro ao processar: " + e);
        }
    }

    private void ola(WebSocket conn, Sessao s, String[] p) throws Exception {
        if (s.fase != Fase.NOVA) { violar(conn, "segundo OLA"); return; }
        if ((p.length != 2 && p.length != 4) || !ID.matcher(p[1]).matches()) {
            violar(conn, "OLA malformado"); return;
        }
        String id = p[1];
        String registada = chaveRegistada(id);

        if (p.length == 2) {                       // religação
            if (registada == null) { violar(conn, "id desconhecido: " + id); return; }
            s.chaveB64 = registada;
            s.primeiroRegisto = false;
        } else {                                   // 1.º registo (ou OLA completo)
            if (registada != null) {
                if (!registada.equals(p[2])) { violar(conn, "chave diferente para o id " + id); return; }
                s.chaveB64 = registada;
                s.primeiroRegisto = false;
            } else {
                if (!tokenValido(tokens.get(p[3]))) { violar(conn, "token inválido, usado ou expirado"); return; }
                s.chaveB64 = p[2];
                s.token = p[3];
                s.primeiroRegisto = true;
            }
        }
        s.chave = lerChavePublica(s.chaveB64);
        s.id = id;

        byte[] nonce = new byte[32];
        RNG.nextBytes(nonce);
        s.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        s.fase = Fase.DESAFIADA;
        conn.send("DESAFIO;" + s.nonceB64);
    }

    private void prova(WebSocket conn, Sessao s, String[] p) throws Exception {
        if (s.fase != Fase.DESAFIADA || p.length != 3) { violar(conn, "PROVA fora de ordem"); return; }
        String nonce = s.nonceB64;
        s.nonceB64 = null;                          // o nonce só serve uma tentativa
        if (!p[1].equals(s.id)) { violar(conn, "PROVA com id diferente do OLA"); return; }
        if (!verificarProva(s.chave, s.id, nonce, p[2])) { violar(conn, "PROVA inválida (" + s.id + ")"); return; }

        if (s.primeiroRegisto) {
            // só agora, com a PROVA válida, se consome o token e se grava a réplica
            if (!tokenValido(tokens.remove(s.token))) { violar(conn, "token inválido, usado ou expirado"); return; }
            if (!registar(s.id, s.chaveB64)) { violar(conn, "id já registado: " + s.id); return; }
            eventos.accept("REGISTO " + s.id);
        }
        s.fase = Fase.AUTENTICADA;
        WebSocket antiga = ligacoes.put(s.id, conn);
        if (antiga != null && antiga != conn) antiga.close(CloseFrame.NORMAL, "substituída");
        eventos.accept("AUTENTICADA " + s.id);
    }

    private void sub(WebSocket conn, Sessao s, String[] p) {
        if (s.fase != Fase.AUTENTICADA || p.length != 2) { violar(conn, "SUB fora de ordem"); return; }
        String t = p[1];
        if (!t.equals("tpf-r-" + s.id) && !t.equals("tpf-ctl")) {
            violar(conn, s.id + " tentou subscrever " + t); return;
        }
        subscricoes.computeIfAbsent(t, k -> ConcurrentHashMap.newKeySet()).add(conn);
    }

    private void pub(WebSocket conn, Sessao s, String[] p) {
        if (s.fase != Fase.AUTENTICADA || p.length != 3) { violar(conn, "PUB fora de ordem"); return; }
        if (!p[1].equals("tpf-lider")) { violar(conn, s.id + " tentou publicar em " + p[1]); return; }
        ouvinteLider.accept(s.id, p[2]);            // id autenticado, nunca o que vem escrito
    }

    private void violar(WebSocket conn, String motivo) {
        Sessao s = sessoes.get(conn);
        String quem = (s != null && s.id != null) ? s.id : String.valueOf(conn.getRemoteSocketAddress());
        eventos.accept("ERRO " + quem + ": " + motivo);
        conn.close(CloseFrame.POLICY_VALIDATION, "protocolo");
    }

    // ================= API para o líder =================

    /** Envia só às ligações que subscreveram o tópico. Devolve quantas receberam. */
    public int publish(String topico, String mensagem) {
        Set<WebSocket> set = subscricoes.get(topico);
        if (set == null) return 0;
        int n = 0;
        for (WebSocket c : set) {
            if (c.isOpen()) {
                try { c.send(mensagem); n++; } catch (Exception e) { /* ligação a fechar */ }
            }
        }
        return n;
    }

    /** /replica-remover: revoga a chave e desliga a réplica se estiver ligada. */
    public boolean revogar(String id) throws IOException {
        boolean existia;
        synchronized (lockFicheiro) {
            existia = registadas.remove(id) != null;
            if (existia) gravarReplicas();
        }
        WebSocket c = ligacoes.get(id);
        if (c != null) c.close(CloseFrame.NORMAL, "revogada");
        if (existia) eventos.accept("REVOGADA " + id);
        return existia;
    }
    public boolean estaRegistada(String id) { return chaveRegistada(id) != null; }
    

    public boolean estaLigada(String id) { return ligacoes.containsKey(id); }

    // ================= criptografia =================

    static PublicKey lerChavePublica(String b64) throws Exception {
        return KeyFactory.getInstance("Ed25519")
                .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(b64)));
    }

    /** A assinatura cobre "tpf-registo|" + id + "|" + nonceB64 (UTF-8). */
    static boolean verificarProva(PublicKey chave, String id, String nonceB64, String assinaturaB64) {
        try {
            Signature sig = Signature.getInstance("Ed25519");
            sig.initVerify(chave);
            sig.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            return sig.verify(Base64.getDecoder().decode(assinaturaB64));
        } catch (Exception e) {
            return false;
        }
    }

    // ================= replicas.txt =================

    private String chaveRegistada(String id) {
        synchronized (lockFicheiro) { return registadas.get(id); }
    }

    private boolean registar(String id, String chaveB64) throws IOException {
        synchronized (lockFicheiro) {
            if (registadas.containsKey(id)) return false;
            registadas.put(id, chaveB64);
            gravarReplicas();
            return true;
        }
    }

    private void carregarReplicas() throws IOException {
        if (!Files.exists(replicasTxt)) return;
        for (String l : Files.readAllLines(replicasTxt, StandardCharsets.UTF_8)) {
            if (l.isBlank()) continue;
            String[] p = l.split(";", -1);
            if (p.length == 2) registadas.put(p[0], p[1]);
        }
    }

    /** Chamar com lockFicheiro tomado. Temporário + ATOMIC_MOVE. */
    private void gravarReplicas() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (var e : new TreeMap<>(registadas).entrySet())
            sb.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        Path tmp = replicasTxt.resolveSibling(replicasTxt.getFileName() + ".tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        Files.move(tmp, replicasTxt, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}