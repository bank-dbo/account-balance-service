package ru.arman.account.service;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

@Component
public class SnapshotChecksumCalculator {
    private static final byte[] INITIAL_STATE = new byte[32];

    public String initialChecksum() {
        return HexFormat.of().formatHex(INITIAL_STATE);
    }

    public String append(String previousChecksum, JsonNode record) {
        if (previousChecksum == null || !previousChecksum.matches("(?i)^[0-9a-f]{64}$")) {
            throw new IllegalArgumentException("Invalid previous snapshot checksum state");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(HexFormat.of().parseHex(previousChecksum));
            digest.update(canonicalJson(record).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    private String canonicalJson(JsonNode node) {
        if (node == null || node.isNull()) {
            return "null";
        }
        if (node.isObject()) {
            Map<String, JsonNode> fields = new TreeMap<>();
            node.fields().forEachRemaining(entry -> fields.put(entry.getKey(), entry.getValue()));
            StringBuilder result = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<String, JsonNode> entry : fields.entrySet()) {
                if (!first) {
                    result.append(',');
                }
                first = false;
                result.append(new com.fasterxml.jackson.databind.node.TextNode(entry.getKey()).toString());
                result.append(':').append(canonicalJson(entry.getValue()));
            }
            return result.append('}').toString();
        }
        if (node.isNumber()) {
            if (node.isIntegralNumber()) {
                return node.bigIntegerValue().toString();
            }
            return node.decimalValue().stripTrailingZeros().toPlainString();
        }
        if (node.isArray()) {
            StringBuilder result = new StringBuilder("[");
            for (int i = 0; i < node.size(); i++) {
                if (i > 0) {
                    result.append(',');
                }
                result.append(canonicalJson(node.get(i)));
            }
            return result.append(']').toString();
        }
        return node.toString();
    }
}
