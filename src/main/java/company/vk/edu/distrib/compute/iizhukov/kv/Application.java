package company.vk.edu.distrib.compute.iizhukov.kv;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import com.sun.net.httpserver.HttpServer;
import company.vk.edu.distrib.compute.iizhukov.kv.api.helpers.middlewares.ErrorHandlingMiddleware;
import company.vk.edu.distrib.compute.iizhukov.kv.api.v0.EntityController;
import company.vk.edu.distrib.compute.iizhukov.kv.api.v0.StatusController;
import company.vk.edu.distrib.compute.iizhukov.shared.http.BaseController;
import company.vk.edu.distrib.compute.iizhukov.shared.http.Middleware;
import company.vk.edu.distrib.compute.kv.KVService;

public final class Application implements KVService {
    private final List<Middleware> middlewares = List.of(new ErrorHandlingMiddleware());
    private final HttpServer server;
    private final FileDao dao;
    private final ExecutorService executor;
    private final Replicator replicator;
    private final AtomicBoolean stopped = new AtomicBoolean();

    public Application(int port) throws IOException {
        this(port, Path.of("/tmp/iizhukov-kv", Integer.toString(port), "data.db"));
    }

    public Application(int port, Path dataPath) throws IOException {
        this(port, Executors.newVirtualThreadPerTaskExecutor(), dataPath);
    }

    public Application(int port, int threads, Path dataPath) throws IOException {
        this(port, Executors.newFixedThreadPool(threads), dataPath);
    }

    private Application(int port, ExecutorService executor, Path dataPath) throws IOException {
        this.executor = executor;
        try {
            server = HttpServer.create(new InetSocketAddress(port), 0);
            try {
                dao = new FileDao(dataPath);
            } catch (IOException | RuntimeException e) {
                server.start();
                server.stop(0);
                throw e;
            }
        } catch (IOException | RuntimeException e) {
            executor.close();
            throw e;
        }
        replicator = new Replicator(port, dao);
        server.setExecutor(executor);

        var registry = List.<BaseController<?>>of(
                new StatusController(dao::isOpen),
                new EntityController(replicator)
        );

        registry.forEach(controller -> server.createContext(
                controller.path(),
                controller.handler(middlewares)
        ));
    }

    @Override
    public void start() {
        server.start();
    }

    @Override
    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        server.stop(0);

        executor.close();
        replicator.close();

        try {
            dao.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
