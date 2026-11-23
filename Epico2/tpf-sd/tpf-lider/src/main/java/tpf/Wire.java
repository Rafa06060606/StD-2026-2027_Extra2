package tpf;

public final class Wire {
    // ---- Sprint E2-02 (inalterado) ----
    public static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunk.maxBytes", 65_536);
    public static final int PAD_BYTES = Integer.getInteger("tpf.pad.bytes", 4_096);
    public static final long SELAGEM_MS = Long.getLong("tpf.selagem.ms", 5_000L);
    public static final int KEY_VERSION = 1;

    // ---- Sprint E2-03 ----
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

    /**
     * R pode mudar com /config r (a reconciliação é de um sprint seguinte),
     * por isso não é final. volatile porque várias threads o leem.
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
    }
}