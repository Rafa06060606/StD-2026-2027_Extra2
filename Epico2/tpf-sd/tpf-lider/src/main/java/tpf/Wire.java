package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

public final class Wire {
    // ---- Sprint E2-02 (inalterado) ----
    public static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunk.maxBytes", 65_536);
    public static final int PAD_BYTES = Integer.getInteger("tpf.pad.bytes", 4_096);
    public static final long SELAGEM_MS = Long.getLong("tpf.selagem.ms", 5_000L);
    public static final int KEY_VERSION = 1;

    // ---- Sprint E2-03 (inalterado) ----
    public static final int PORTO = Integer.getInteger("tpf.porto", 8765);

    public static final long PERIODO_HB_MS = Long.getLong("tpf.hb.periodoMs", 2_000L);
    public static final long SUSPEITA_MS = Long.getLong("tpf.hb.suspeitaMs", 6_000L);
    public static final long MORTA_MS = Long.getLong("tpf.hb.mortaMs", 10_000L);

    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.token.validadeMs", 600_000L);

    public static final int W_MIN = Integer.getInteger("tpf.wmin", 2);
    public static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ack.timeoutMs", 4_000L);
    public static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);

    public static final long MARGEM_BYTES = Long.getLong("tpf.margemBytes", 65_536L);
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));

    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoff.minMs", 1_000L);
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoff.maxMs", 30_000L);

    // ---- Sprint E2-04 ----
    /** Período do reconciliador (reparar, excesso, posse). */
    public static final long RECONCILIACAO_MS = Long.getLong("tpf.reconciliacao", 5_000L);
    /**
     * Período máximo entre manifestos (também se publica logo que o catálogo muda).
     * 30 s: ~6 rondas de reconciliação. Se for curto, gasta rede e espaço nas réplicas
     * sem ganho; se for longo, aumenta o que se perde ao recuperar de um disco perdido.
     */
    public static final long MANIFESTO_MS = Long.getLong("tpf.manifesto", 30_000L);
    /** Tempo que recuperarTudo() espera pelas respostas a MANIFESTO? / INVENTARIO?. */
    public static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10_000L);
    /** Máximo de chunks reparados por ronda do reconciliador. */
    public static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);
    /** Desafios de posse pré-calculados por chunk (fixo, sem propriedade). */
    public static final int DESAFIOS_POR_CHUNK = 8;
    /** Bytes lidos em cada desafio de posse (fixo, sem propriedade). */
    public static final int DESAFIO_BYTES = 1024;

    /**
     * R pode mudar com /config r; o reconciliador converge para o novo valor.
     * volatile porque várias threads o leem.
     */
    private static volatile int r = Integer.getInteger("tpf.R", 3);

    public static int r() { return r; }
    public static void setR(int novo) {
        if (novo < 1) throw new IllegalArgumentException("R tem de ser >= 1.");
        r = novo;
    }

    /** Maioria de R: ⌊R/2⌋+1 (calculada, não é constante). */
    public static int maioria(int r) { return r / 2 + 1; }

    /** ACK necessários para DURAVEL: max(W_MIN, ⌊R/2⌋+1). R=3 -> 2; R=5 -> 3. */
    public static int acksNecessarios(int r) { return Math.max(W_MIN, maioria(r)); }

    private Wire() { }

    public static void validarConfiguracao() {
        if (CHUNK_MAX_BYTES <= 0) throw new IllegalArgumentException("tpf.chunk.maxBytes tem de ser positivo.");
        if (PAD_BYTES <= 0) throw new IllegalArgumentException("tpf.pad.bytes tem de ser positivo.");
        if (SELAGEM_MS <= 0) throw new IllegalArgumentException("tpf.selagem.ms tem de ser positivo.");

        if (PORTO < 1 || PORTO > 65_535) throw new IllegalArgumentException("tpf.porto inválido.");
        if (PERIODO_HB_MS <= 0) throw new IllegalArgumentException("tpf.hb.periodoMs tem de ser positivo.");
        if (SUSPEITA_MS <= PERIODO_HB_MS) throw new IllegalArgumentException("SUSPEITA_MS tem de ser > PERIODO_HB_MS.");
        if (MORTA_MS <= SUSPEITA_MS) throw new IllegalArgumentException("MORTA_MS tem de ser > SUSPEITA_MS.");
        if (TOKEN_VALIDADE_MS <= 0) throw new IllegalArgumentException("tpf.token.validadeMs tem de ser positivo.");
        if (r < 1) throw new IllegalArgumentException("tpf.R tem de ser >= 1.");
        if (W_MIN < 1) throw new IllegalArgumentException("tpf.wmin tem de ser >= 1.");
        if (ACK_TIMEOUT_MS <= 0) throw new IllegalArgumentException("tpf.ack.timeoutMs tem de ser positivo.");
        if (MAX_RONDAS < 1) throw new IllegalArgumentException("tpf.maxRondas tem de ser >= 1.");
        if (MARGEM_BYTES < 0) throw new IllegalArgumentException("tpf.margemBytes não pode ser negativo.");
        if (ALFA < 0) throw new IllegalArgumentException("tpf.alfa não pode ser negativo.");
        if (BACKOFF_MIN_MS <= 0 || BACKOFF_MAX_MS < BACKOFF_MIN_MS)
            throw new IllegalArgumentException("Backoff inválido.");

        if (RECONCILIACAO_MS <= 0) throw new IllegalArgumentException("tpf.reconciliacao tem de ser positivo.");
        if (MANIFESTO_MS <= 0) throw new IllegalArgumentException("tpf.manifesto tem de ser positivo.");
        if (ESPERA_MANIFESTO_MS <= 0) throw new IllegalArgumentException("tpf.esperaManifesto tem de ser positivo.");
        if (REPARACOES_POR_RONDA < 1) throw new IllegalArgumentException("tpf.reparacoes tem de ser >= 1.");
    }

    /** Identificador de pedido para respostas espontâneas (sem pedido do líder). */
    public static final String SEM_PEDIDO = "-";

    /** HB;<replica>;<usados>;<quota>;<versaoManifesto>  réplica -> líder (E2-03 + versão). */
    public record Heartbeat(String replica, long usados, long quota, long versaoManifesto) {
        public String encode() { return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto; }
        public static Heartbeat decode(String msg) {
            String[] p = campos(msg, "HB", 5);
            return new Heartbeat(p[1], num(p[2]), num(p[3]), num(p[4]));
        }
    }

    /** FETCH;<pedido>;<chunkId>  líder -> tpf-r-<id> */
    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        public static Fetch decode(String msg) {
            String[] p = campos(msg, "FETCH", 3);
            return new Fetch(p[1], p[2]);
        }
    }

    /** DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>  réplica -> tpf-lider */
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
        public static Data decode(String msg) {
            String[] p = campos(msg, "DATA", 8);
            return new Data(p[1], p[2], p[3], (int) num(p[4]), de64(p[5]), de64(p[6]), de64(p[7]));
        }
    }

    /** DELETE;<chunkId>  líder -> tpf-r-<id> */
    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }
        public static Delete decode(String msg) {
            String[] p = campos(msg, "DELETE", 2);
            return new Delete(p[1]);
        }
    }

    /** MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
     *  líder -> tpf-r-<id>  e  réplica -> tpf-lider (resposta a MANIFESTO?). */
    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
        public static Manifesto decode(String msg) {
            String[] p = campos(msg, "MANIFESTO", 7);
            return new Manifesto(num(p[1]), p[2], (int) num(p[3]), de64(p[4]), de64(p[5]), de64(p[6]));
        }
    }

    /** MANIFESTO?;<pedido>  líder -> tpf-ctl */
    public record ManifestoPedido(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }
        public static ManifestoPedido decode(String msg) {
            String[] p = campos(msg, "MANIFESTO?", 2);
            return new ManifestoPedido(p[1]);
        }
    }

    /** INVENTARIO?;<pedido>  líder -> tpf-r-<id> | tpf-ctl */
    public record InventarioPedido(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }
        public static InventarioPedido decode(String msg) {
            String[] p = campos(msg, "INVENTARIO?", 2);
            return new InventarioPedido(p[1]);
        }
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...  réplica -> tpf-lider */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public Inventario { chunkIds = List.copyOf(chunkIds); }
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }
        public static Inventario decode(String msg) {
            String[] p = campos(msg, "INVENTARIO", 5);
            List<String> ids = p[4].isEmpty() ? List.of() : List.of(p[4].split(","));
            if (ids.size() != num(p[3])) throw new IllegalArgumentException("INVENTARIO: n não coincide com a lista");
            return new Inventario(p[1], p[2], ids);
        }
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>  líder -> tpf-r-<id> */
    public record PossePedido(String pedido, String chunkId, long inicio, int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + b64(nonce);
        }
        public static PossePedido decode(String msg) {
            String[] p = campos(msg, "POSSE?", 6);
            return new PossePedido(p[1], p[2], num(p[3]), (int) num(p[4]), de64(p[5]));
        }
    }

    /** POSSE;<replica>;<pedido>;<sha256(nonce || bytes) em hex>  réplica -> tpf-lider */
    public record Posse(String replica, String pedido, String hash) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + hash; }
        public static Posse decode(String msg) {
            String[] p = campos(msg, "POSSE", 4);
            return new Posse(p[1], p[2], p[3]);
        }
    }

    /** Tipo (1.º campo) de uma mensagem, para o despacho num switch. */
    public static String tipo(String msg) {
        int i = msg.indexOf(';');
        return i < 0 ? msg : msg.substring(0, i);
    }

    /** Hash SHA-256 em hexadecimal minúsculo. */
    public static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }

    // ---------- auxiliares ----------

    private static String[] campos(String msg, String tipo, int n) {
        String[] p = msg.split(";", -1);
        if (p.length != n || !p[0].equals(tipo))
            throw new IllegalArgumentException(tipo + " malformado (" + p.length + " campos, esperados " + n + ")");
        return p;
    }

    private static long num(String s) {
        try { return Long.parseLong(s); }
        catch (NumberFormatException e) { throw new IllegalArgumentException("número inválido: " + s); }
    }

    private static String b64(byte[] b) { return Base64.getEncoder().encodeToString(b); }

    private static byte[] de64(String s) {
        try { return Base64.getDecoder().decode(s.getBytes(StandardCharsets.US_ASCII)); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("Base64 inválido"); }
    }

    // ---- Falhas injetadas do enunciado E2-04 (todas desligadas por omissão) ----
    /** Falha 1 (líder): a escolha de réplicas não reserva espaço (-Dtpf.falha.semReserva=true). */
    /** recuperarTudo espera tanto tempo (no máximo) que TODAS as réplicas de replicas.txt se liguem; > backoff máximo das réplicas. */
    public static final long ESPERA_REPLICAS_RECUPERACAO_MS = Long.getLong("tpf.esperaReplicas", 45_000L);
    public static final boolean FALHA_SEM_RESERVA = Boolean.getBoolean("tpf.falha.semReserva");
    /** Falha 2 (líder): chunkId = SHA-256 do texto EM CLARO (-Dtpf.falha.chunkIdClaro=true). */
    public static final boolean FALHA_CHUNKID_CLARO = Boolean.getBoolean("tpf.falha.chunkIdClaro");
    /** Falha 3 (réplica): ACK antes de gravar (-Dtpf.falha.ackAntes=true), com atraso para dar tempo ao kill. */
    public static final boolean FALHA_ACK_ANTES = Boolean.getBoolean("tpf.falha.ackAntes");
    public static final long FALHA_ACK_ANTES_ATRASO_MS = Long.getLong("tpf.falha.ackAntesAtrasoMs", 5_000L);
    /** Falha 4 (líder): o reconciliador só conta réplicas VIVA (-Dtpf.falha.soVivas=true). */
    public static final boolean FALHA_SO_VIVAS = Boolean.getBoolean("tpf.falha.soVivas");
    /** Falha 5 (líder): recuperarTudo aceita o 1.º manifesto que autentica (-Dtpf.falha.primeiroManifesto=true). */
    public static final boolean FALHA_PRIMEIRO_MANIFESTO = Boolean.getBoolean("tpf.falha.primeiroManifesto");
    /** Falha 6 (líder): nonce a zero em todos os chunks (-Dtpf.falha.nonceZero=true). */
    public static final boolean FALHA_NONCE_ZERO = Boolean.getBoolean("tpf.falha.nonceZero");

    public static final boolean FALHA_CORROMPER_CHUNK =
            Boolean.getBoolean("tpf.falha.corromperChunk");
    public static final boolean FALHA_POSSE_ERRADA =
            Boolean.getBoolean("tpf.falha.posseErrada");
    public static final boolean FALHA_MANIFESTO_ANTIGO =
            Boolean.getBoolean("tpf.falha.manifestoAntigo");
    public static final boolean FALHA_MANIFESTO_FORJADO =
            Boolean.getBoolean("tpf.falha.manifestoForjado");
    public static final long FALHA_RESPOSTA_ATRASADA_MS =
            Long.getLong("tpf.falha.respostaAtrasadaMs", 0L);
    public static final boolean FALHA_IDENTIDADE_MENTIDA =
            Boolean.getBoolean("tpf.falha.identidadeMentida");
}