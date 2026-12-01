package tpf;

import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.util.Base64;
import java.util.concurrent.*;

public class PubSubHubTeste {
    static final int PORTO = 18765;
    static PubSubHub hub;
    static final BlockingQueue<String> lider = new LinkedBlockingQueue<>();

    static void verifica(boolean ok, String msg) {
        if (!ok) throw new AssertionError("FALHOU: " + msg);
        System.out.println("OK: " + msg);
    }

    static final class Cliente implements WebSocket.Listener {
        final BlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> fechado = new CompletableFuture<>();
        final StringBuilder buf = new StringBuilder();
        WebSocket ws;

        static Cliente ligar() {
            Cliente c = new Cliente();
            c.ws = HttpClient.newHttpClient().newWebSocketBuilder()
                    .buildAsync(URI.create("ws://localhost:" + PORTO), c).join();
            return c;
        }
        @Override public CompletionStage<?> onText(WebSocket w, CharSequence d, boolean last) {
            buf.append(d);
            if (last) { recebidas.add(buf.toString()); buf.setLength(0); }
            w.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket w, int code, String r) {
            fechado.complete(null); return null;
        }
        @Override public void onError(WebSocket w, Throwable e) { fechado.complete(null); }

        void enviar(String s) { ws.sendText(s, true).join(); }
        String esperar() throws InterruptedException { return recebidas.poll(1500, TimeUnit.MILLISECONDS); }
        boolean fechou() {
            try { fechado.get(1500, TimeUnit.MILLISECONDS); return true; }
            catch (Exception e) { return false; }
        }
    }

    static String b64(byte[] b) { return Base64.getEncoder().encodeToString(b); }

    static String assinar(PrivateKey k, String id, String nonce) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(k);
        s.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        return b64(s.sign());
    }

    /** chaveNoOla == null -> "OLA;id" (religação). assinaCom permite simular chave errada. */
    static Cliente autenticar(String id, PublicKey chaveNoOla, String token, PrivateKey assinaCom) throws Exception {
        Cliente c = Cliente.ligar();
        c.enviar(chaveNoOla == null ? "OLA;" + id : "OLA;" + id + ";" + b64(chaveNoOla.getEncoded()) + ";" + token);
        String d = c.esperar();
        if (d == null || !d.startsWith("DESAFIO;")) return c;      // o hub fechou
        c.enviar("PROVA;" + id + ";" + assinar(assinaCom, id, d.substring(8)));
        return c;
    }

    /** Autenticada de facto: consegue subscrever e receber. */
    static boolean funciona(Cliente c, String id) throws Exception {
        c.enviar("SUB;tpf-r-" + id);
        Thread.sleep(300);
        return hub.publish("tpf-r-" + id, "PING") == 1 && "PING".equals(c.esperar());
    }

    static KeyPair par() throws Exception { return KeyPairGenerator.getInstance("Ed25519").generateKeyPair(); }

    public static void main(String[] args) throws Exception {
        Path rep = Files.createTempDirectory("hub-teste").resolve("replicas.txt");
        hub = new PubSubHub(PORTO, rep, System.out::println, (id, m) -> lider.add(id + "|" + m));
        hub.start();
        Thread.sleep(500);
        KeyPair k1 = par(), k2 = par(), k3 = par();

        String t1 = hub.gerarToken();
        Cliente r1 = autenticar("r1", k1.getPublic(), t1, k1.getPrivate());
        verifica(funciona(r1, "r1"), "1.º registo com token válido");
        verifica(Files.readString(rep).startsWith("r1;"), "r1 gravada em replicas.txt");

        verifica(autenticar("r2", k2.getPublic(), t1, k2.getPrivate()).fechou(), "token reutilizado recusado");

        String tExp = hub.gerarTokenCom(System.currentTimeMillis() - Wire.TOKEN_VALIDADE_MS - 1);
        verifica(autenticar("r2", k2.getPublic(), tExp, k2.getPrivate()).fechou(), "token expirado recusado");

        String t3 = hub.gerarToken();
        verifica(autenticar("r3", k3.getPublic(), t3, k2.getPrivate()).fechou(), "PROVA com outra chave recusada");
        verifica(!Files.readString(rep).contains("r3;"), "r3 não foi gravada");
        Cliente r3 = autenticar("r3", k3.getPublic(), t3, k3.getPrivate());
        verifica(funciona(r3, "r3"), "token não é consumido por uma PROVA inválida");

        Cliente r1b = autenticar("r1", null, null, k1.getPrivate());
        verifica(funciona(r1b, "r1"), "religação só com OLA;id");
        verifica(r1.fechou(), "ligação antiga do mesmo id é substituída");

        verifica(autenticar("r1", k2.getPublic(), hub.gerarToken(), k2.getPrivate()).fechou(),
                "id registado com chave diferente recusado");
        verifica(autenticar("zz", null, null, k1.getPrivate()).fechou(), "religação de id desconhecido recusada");
        verifica(autenticar("r1", null, null, k2.getPrivate()).fechou(), "religação assinada com outra chave recusada");

        Cliente y = Cliente.ligar();
        y.enviar("PUB;tpf-lider;HB;r1;0;1");
        verifica(y.fechou(), "PUB antes da PROVA desliga o cliente");

        r1b.enviar("PUB;tpf-lider;HB;r1;0;100");
        verifica("r1|HB;r1;0;100".equals(lider.poll(1500, TimeUnit.MILLISECONDS)),
                "PUB em tpf-lider chega ao líder com o id autenticado");

        verifica(hub.publish("tpf-r-r3", "STORE;x") == 1 && "STORE;x".equals(r3.esperar()),
                "publish só chega ao subscritor do tópico");
        verifica(hub.publish("tpf-r-r1", "STORE;y") == 1 && r3.esperar() == null,
                "r3 não recebe o que é para r1");

        r1b.enviar("SUB;tpf-r-r3");
        verifica(r1b.fechou(), "SUB no tópico de outra réplica desliga o cliente");

        Cliente r1c = autenticar("r1", null, null, k1.getPrivate());
        verifica(funciona(r1c, "r1"), "r1 volta a ligar");
        r1c.enviar("PUB;tpf-r-r3;x");
        verifica(r1c.fechou(), "PUB no tópico de outra réplica desliga o cliente");

        hub.revogar("r3");
        verifica(r3.fechou() && !Files.readString(rep).contains("r3;"), "revogar desliga e remove de replicas.txt");

        System.out.println("\nTodos os testes passaram.");
        hub.stop(1000);
        System.exit(0);
    }
}