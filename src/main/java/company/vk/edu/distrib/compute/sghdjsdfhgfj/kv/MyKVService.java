package company.vk.edu.distrib.compute.sghdjsdfhgfj.kv;

import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpServer;
import company.vk.edu.distrib.compute.kv.KVService;
import company.vk.edu.distrib.compute.sghdjsdfhgfj.CustomHttpHandler;
import company.vk.edu.distrib.compute.sghdjsdfhgfj.CustomHttpHandlerTranslator;
import company.vk.edu.distrib.compute.sghdjsdfhgfj.PersistentDao;
import company.vk.edu.distrib.compute.sghdjsdfhgfj.urlshortener.RequestUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MyKVService implements KVService {
    private final HttpServer server;
    private static final Logger LOGGER = LoggerFactory.getLogger(MyKVService.class);
    private final ExecutorService executor;

    public MyKVService(int port) throws IOException {
        InetSocketAddress addr = new InetSocketAddress(port);
        executor = Executors.newFixedThreadPool(8);
        server = HttpServer.create(addr, 0);
        server.setExecutor(executor);
        Path tempDir = Files.createTempDirectory("sghdjsdfhgfj");
        PersistentDao storage = new PersistentDao(tempDir.resolve(RequestUtils.generateId()));

        addContext("/v0/status", new StatusHandler());
        addContext("/v0/entity", new StorageHandler(port, storage));
    }

    @Override
    public void start() {
        if (LOGGER.isInfoEnabled()) {
            LOGGER.info("Starting MyKVService at {}", server.getAddress());
        }
        server.start();
    }

    @Override
    public void stop() {
        if (LOGGER.isInfoEnabled()) {
            LOGGER.info("Stopping MyKVService at {}", server.getAddress());
        }
        server.stop(5);
        executor.shutdown();
    }

    private HttpContext addContext(String path, CustomHttpHandler handler) {
        return server.createContext(path, new CustomHttpHandlerTranslator(handler));
    }
}
