package company.vk.edu.distrib.compute.dariabelll.kv;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

final class KVRequestUtils {

    private static final String METHOD_GET = "GET";
    private static final String METHOD_PUT = "PUT";
    private static final String METHOD_DELETE = "DELETE";
    private static final String STATUS_ENDPOINT = "/v0/status";

    private static final String ENTITY_ENDPOINT = "/v0/entity";
    private static final String QUERY_SEPARATOR = "&";
    private static final String ACK_PARAMETER_NAME = "ack";
    private static final String CLUSTER_PROPERTY = "CLUSTER";
    private static final String REPLICATION_FACTOR_PROPERTY = "REPLICATION_FACTOR";
    private static final String CLUSTER_SEPARATOR = ",";
    private static final int HTTP_PAYLOAD_TOO_LARGE = 413;
    private static final int HTTP_INTERNAL_SERVER_ERROR = 500;
    private static final int MAX_VALUE_SIZE = 1024 * 1024;
    private static final String ID_QUERY_PARAMETER = "id=";
    private static final String ACK_QUERY_PARAMETER = "ack=";
    private static final byte[] EMPTY_BODY = new byte[0];

    private KVRequestUtils() {
    }

    static byte[] readValue(HttpExchange exchange, String method) throws IOException {
        if (!METHOD_PUT.equals(method)) {
            return EMPTY_BODY;
        }
        byte[] value = exchange.getRequestBody().readNBytes(MAX_VALUE_SIZE + 1);
        if (value.length > MAX_VALUE_SIZE) {
            throw new RequestBodyTooLargeException();
        }
        return value;
    }

    static int getReadErrorStatus(IOException error) {
        return error instanceof RequestBodyTooLargeException
                ? HTTP_PAYLOAD_TOO_LARGE : HTTP_INTERNAL_SERVER_ERROR;
    }

    static @Nullable String extractKey(URI uri) {
        String query = uri.getRawQuery();
        if (query == null) {
            return null;
        }
        for (String param : query.split(QUERY_SEPARATOR)) {
            if (param.startsWith(ID_QUERY_PARAMETER)) {
                String key = URLDecoder.decode(
                        param.substring(ID_QUERY_PARAMETER.length()), StandardCharsets.UTF_8
                );
                return key.isEmpty() ? null : key;
            }
        }
        return null;
    }

    static int extractAck(URI uri) {
        String query = uri.getRawQuery();
        if (query == null) {
            return 1;
        }
        for (String param : query.split(QUERY_SEPARATOR)) {
            if (ACK_PARAMETER_NAME.equals(param)) {
                throw new IllegalArgumentException("Missing ack value");
            }
            if (param.startsWith(ACK_QUERY_PARAMETER)) {
                String value = URLDecoder.decode(
                        param.substring(ACK_QUERY_PARAMETER.length()), StandardCharsets.UTF_8
                );
                return Integer.parseInt(value);
            }
        }
        return 1;
    }

    static List<String> getAllowedMethods(String path) {
        return switch (path) {
            case STATUS_ENDPOINT -> List.of(METHOD_GET);
            case ENTITY_ENDPOINT -> List.of(METHOD_GET, METHOD_PUT, METHOD_DELETE);
            default -> List.of();
        };
    }

    static @Nullable ReplicationConfig readReplicationConfig() {
        String cluster = System.getProperty(CLUSTER_PROPERTY);
        if (cluster == null || cluster.isBlank()) {
            return null;
        }
        int[] ports = Arrays.stream(cluster.split(CLUSTER_SEPARATOR, -1))
                .map(String::strip)
                .mapToInt(Integer::parseInt)
                .toArray();
        String factor = System.getProperty(REPLICATION_FACTOR_PROPERTY);
        int replicationFactor = factor == null ? ports.length : Integer.parseInt(factor.strip());
        return new ReplicationConfig(ports, replicationFactor);
    }

    private static final class RequestBodyTooLargeException extends IOException {
        private static final long serialVersionUID = 1L;
    }
}
