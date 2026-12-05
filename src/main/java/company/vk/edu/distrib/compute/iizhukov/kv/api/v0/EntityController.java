package company.vk.edu.distrib.compute.iizhukov.kv.api.v0;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import company.vk.edu.distrib.compute.iizhukov.kv.Replicator;
import company.vk.edu.distrib.compute.iizhukov.shared.http.BaseController;
import company.vk.edu.distrib.compute.iizhukov.shared.http.HttpStatus;
import company.vk.edu.distrib.compute.iizhukov.shared.http.Request;
import company.vk.edu.distrib.compute.iizhukov.shared.http.Response;

public final class EntityController extends BaseController<byte[]> {
    private static final int PARAMETER_PARTS = 2;
    private final Replicator replicator;

    public EntityController(Replicator replicator) {
        super(0);
        this.replicator = replicator;
    }

    @Override
    public String path() {
        return "/v0/entity";
    }

    @Override
    protected boolean matches(Request request) {
        return path().equals(request.path());
    }

    @Override
    public Response get(Request request) {
        return execute(request);
    }

    @Override
    public Response put(Request request) {
        return execute(request);
    }

    @Override
    public Response delete(Request request) {
        return execute(request);
    }

    private Response execute(Request request) {
        Map<String, String> parameters = parameters(request.query());
        String key = parameters.get("id");
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Missing or empty id");
        }

        int ack = Integer.parseInt(parameters.getOrDefault("ack", "1"));
        Response response = replicator.execute(request, key, ack);
        if (parameters.containsKey("ack") && response.status() == HttpStatus.ACCEPTED.code()) {
            return Response.builder().setStatus(HttpStatus.OK).build();
        }
        return response;
    }

    private static Map<String, String> parameters(String query) {
        var parameters = new HashMap<String, String>();
        for (String part : query.split("&")) {
            String[] pair = part.split("=", PARAMETER_PARTS);
            String name = URLDecoder.decode(pair[0], StandardCharsets.UTF_8);
            String value = pair.length == PARAMETER_PARTS ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "";
            if (parameters.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("Duplicate query parameter");
            }
        }
        return parameters;
    }
}
