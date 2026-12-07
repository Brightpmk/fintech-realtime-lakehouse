package com.fintech.lakehouse.flink;

import java.nio.charset.StandardCharsets;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * Deterministic keyed HMAC-SHA256 pseudonymization UDF for Flink SQL.
 *
 * Reads the secret key exclusively from TaskManager container environment variables
 * inside open() into a transient field so the key never appears in SQL text,
 * execution plans, serialized job graphs, or logs.
 */
public class HmacPseudonymizeFunction extends ScalarFunction {
    private static final long serialVersionUID = 1L;
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private transient SecretKeySpec keySpec;

    @Override
    public void open(FunctionContext context) {
        String key = System.getenv("PII_HMAC_KEY");
        if (key == null || key.isEmpty()) {
            key = System.getenv("PII_HASH_SALT");
        }
        if (key == null || key.length() < 32) {
            throw new IllegalStateException(
                "PII_HMAC_KEY environment variable is required and must be at least 32 characters"
            );
        }
        this.keySpec = new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM);
    }

    public String eval(String prefix, String rawValue) {
        if (rawValue == null) {
            return null;
        }
        String safePrefix = prefix == null ? "" : prefix;
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(this.keySpec);
            byte[] digest = mac.doFinal((safePrefix + rawValue).getBytes(StandardCharsets.UTF_8));
            return safePrefix + toHex(digest);
        } catch (Exception exc) {
            throw new RuntimeException("HMAC-SHA256 pseudonymization failed", exc);
        }
    }

    private static String toHex(byte[] bytes) {
        char[] chars = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int v = bytes[i] & 0xFF;
            chars[i * 2] = HEX[v >>> 4];
            chars[i * 2 + 1] = HEX[v & 0x0F];
        }
        return new String(chars);
    }
}
