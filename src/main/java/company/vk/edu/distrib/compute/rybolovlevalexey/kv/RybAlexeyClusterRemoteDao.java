package company.vk.edu.distrib.compute.rybolovlevalexey.kv;

import company.vk.edu.distrib.compute.Dao;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.NoSuchElementException;

public class RybAlexeyClusterRemoteDao implements Dao<String> {

    private static final String PATH_ENTITY_V0 = "/v0/entity";

    private final HttpClient httpClient;
    private final RybAlexeyRendezvousHash<Integer> hash = new RybAlexeyRendezvousHash<>();

    public RybAlexeyClusterRemoteDao(HttpClient httpClient, int... ports) {
        this.httpClient = httpClient;
        for (int port : ports) {
            hash.add(port);
        }
    }

    @Override
    public String get(String key) throws NoSuchElementException, IllegalArgumentException, IOException {
        final var request = HttpRequest.newBuilder(uri(owner(key), key)).GET().build();
        final var response = send(request);
        return switch (response.statusCode()) {
            case 200 -> response.body();
            case 404 -> throw new NoSuchElementException("No entity for key " + key);
            case 422 -> throw new IllegalArgumentException("Invalid key " + key);
            default -> throw new IOException("KV returned " + response.statusCode());
        };
    }

    @Override
    public void upsert(String key, String value) throws IllegalArgumentException, IOException {
        final var request = HttpRequest.newBuilder(uri(owner(key), key))
            .PUT(HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
            .build();
        final var response = send(request);
        switch (response.statusCode()) {
            case 201 -> {
                // created or replaced
            }
            case 422 -> throw new IllegalArgumentException("Invalid key " + key);
            default -> throw new IOException("KV returned " + response.statusCode());
        }
    }

    @Override
    public void delete(String key) throws IllegalArgumentException, IOException {
        final var request = HttpRequest.newBuilder(uri(owner(key), key)).DELETE().build();
        final var response = send(request);
        switch (response.statusCode()) {
            case 202 -> {
                // accepted
            }
            case 422 -> throw new IllegalArgumentException("Invalid key " + key);
            default -> throw new IOException("KV returned " + response.statusCode());
        }
    }

    @Override
    public void close() throws IOException {
        httpClient.close();
    }

    private int owner(String key) {
        return hash.get(key);
    }

    private HttpResponse<String> send(HttpRequest request) throws IOException {
        try {
            return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while sending request to KV", e);
        }
    }

    private URI uri(int port, String key) {
        final var query = "id=" + URLEncoder.encode(key, StandardCharsets.UTF_8);
        return URI.create(String.format("http://localhost:%d%s", port, PATH_ENTITY_V0)).resolve("?" + query);
    }
}
