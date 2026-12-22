package company.vk.edu.distrib.compute.iizhukov.kv;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import company.vk.edu.distrib.compute.Dao;
import company.vk.edu.distrib.compute.iizhukov.shared.http.HttpStatus;
import company.vk.edu.distrib.compute.iizhukov.shared.http.Request;
import company.vk.edu.distrib.compute.iizhukov.shared.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Replicator implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(Replicator.class);
    private static final String INTERNAL_HEADER = "X-Replica-Request";
    private static final String PUT = "PUT";
    private static final String GET = "GET";
    private static final String DELETE = "DELETE";
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(1);
    private static final int MIN_REPLICAS = 1;
    private static final int MIN_PORT = 1;
    private static final int MAX_PORT = 65535;

    private final int port;
    private final Dao<byte[]> dao;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(REQUEST_TIMEOUT).build();

    public Replicator(int port, Dao<byte[]> dao) {
        this.port = port;
        this.dao = dao;
    }

    public Response execute(Request request, String key, int ack) {
        int[] replicas = replicas(key);
        if (ack < MIN_REPLICAS || ack > replicas.length) {
            throw new IllegalArgumentException("Invalid ack");
        }

        boolean internal = request.headers().entrySet().stream()
                .anyMatch(header -> INTERNAL_HEADER.equalsIgnoreCase(header.getKey())
                        && Boolean.parseBoolean(header.getValue()));
        if (internal) {
            return local(request, key);
        }

        var completions = new ExecutorCompletionService<Response>(executor);
        for (int replica : replicas) {
            completions.submit(() -> replica == port ? local(request, key) : remote(replica, request, key));
        }

        return collect(completions, request.method(), replicas.length, ack);
    }

    private int[] replicas(String key) {
        int[] nodes = Arrays.stream(System.getProperty("CLUSTER", Integer.toString(port)).split(","))
                .map(String::strip).mapToInt(Integer::parseInt).distinct().sorted().toArray();
        int count = Integer.parseInt(System.getProperty("REPLICATION_FACTOR", Integer.toString(nodes.length)));
        if (count < MIN_REPLICAS || count > nodes.length
                || Arrays.stream(nodes).anyMatch(node -> node < MIN_PORT || node > MAX_PORT)) {
            throw new IllegalArgumentException("Invalid replication configuration");
        }

        int first = Arrays.binarySearch(nodes, ClusterRemoteDaoFactory.nodeForKey(key, nodes));
        return IntStream.range(0, count).map(index -> nodes[(first + index) % nodes.length]).toArray();
    }

    private static Response collect(CompletionService<Response> completions, String method, int total, int ack) {
        int confirmed = 0;
        int remaining = total;
        Response result = response(initialStatus(method));

        try {
            while (confirmed < ack && confirmed + remaining >= ack) {
                Response reply = take(completions);
                remaining--;
                if (successful(reply, method)) {
                    confirmed++;
                    if (reply.status() == HttpStatus.OK.code()) {
                        result = reply;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return response(HttpStatus.SERVICE_UNAVAILABLE);
        }

        return confirmed >= ack ? result : response(HttpStatus.SERVICE_UNAVAILABLE);
    }

    private static HttpStatus initialStatus(String method) {
        return switch (method) {
            case GET -> HttpStatus.NOT_FOUND;
            case PUT -> HttpStatus.CREATED;
            default -> HttpStatus.ACCEPTED;
        };
    }

    private static Response take(CompletionService<Response> completions) throws InterruptedException {
        try {
            return completions.take().get();
        } catch (ExecutionException e) {
            if (log.isErrorEnabled()) {
                log.error("Replica operation failed", e.getCause());
            }
            return response(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    private static boolean successful(Response response, String method) {
        return switch (method) {
            case GET -> response.status() == HttpStatus.OK.code() || response.status() == HttpStatus.NOT_FOUND.code();
            case PUT -> response.status() == HttpStatus.CREATED.code();
            case DELETE -> response.status() == HttpStatus.ACCEPTED.code();
            default -> false;
        };
    }

    private Response local(Request request, String key) {
        try {
            return switch (request.method()) {
                case GET -> Response.builder().setStatus(HttpStatus.OK).setContent(dao.get(key)).build();
                case PUT -> {
                    dao.upsert(key, request.rawBody());
                    yield response(HttpStatus.CREATED);
                }
                case DELETE -> {
                    dao.delete(key);
                    yield response(HttpStatus.ACCEPTED);
                }
                default -> response(HttpStatus.METHOD_NOT_ALLOWED);
            };
        } catch (NoSuchElementException e) {
            return response(HttpStatus.NOT_FOUND);
        } catch (IOException e) {
            if (log.isErrorEnabled()) {
                log.error("Local storage operation failed", e);
            }
            return response(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    private Response remote(int replica, Request request, String key) {
        String url = "http://localhost:" + replica + "/v0/entity?id="
                + URLEncoder.encode(key, StandardCharsets.UTF_8);
        var body = PUT.equals(request.method())
                ? HttpRequest.BodyPublishers.ofByteArray(request.rawBody()) : HttpRequest.BodyPublishers.noBody();
        var forwarded = HttpRequest.newBuilder(URI.create(url)).timeout(REQUEST_TIMEOUT)
                .header(INTERNAL_HEADER, Boolean.TRUE.toString()).method(request.method(), body).build();
        try {
            var reply = client.send(forwarded, HttpResponse.BodyHandlers.ofByteArray());
            return new Response(reply.statusCode(), reply.body(), Map.of());
        } catch (IOException e) {
            return response(HttpStatus.SERVICE_UNAVAILABLE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return response(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    private static Response response(HttpStatus status) {
        return Response.builder().setStatus(status).build();
    }

    @Override
    public void close() {
        executor.close();
        client.close();
    }
}
