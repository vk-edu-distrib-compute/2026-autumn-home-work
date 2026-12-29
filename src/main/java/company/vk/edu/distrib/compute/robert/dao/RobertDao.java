package company.vk.edu.distrib.compute.robert.dao;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.NoSuchElementException;
import java.util.concurrent.locks.ReentrantLock;

import company.vk.edu.distrib.compute.Dao;
import company.vk.edu.distrib.compute.robert.validation.InputValidator;

public class RobertDao implements Dao<String> {
    private final ReentrantLock lock;

    private final Path directory;
    private final InputValidator<String> inputValidor;

    public RobertDao(
        Path storageRoot,
        String directoryName,
        InputValidator<String> initInputValidator
    ) throws IOException {
        lock = new ReentrantLock();
        directory = storageRoot.resolve(directoryName);
        inputValidor = initInputValidator;
        Files.createDirectories(directory);
    }

    @Override
    public void close() throws IOException {
        // No close
    }

    @Override
    public String get(String key) throws NoSuchElementException, IOException {
        inputValidor.validateKey(key);

        lock.lock();
        String value;
        try {
            Path file = key2file(key);
            if (!Files.exists(file)) {
                throw new NoSuchElementException();
            }
            value = Files.readString(file);
        } finally {
            lock.unlock();
        }

        return value;
    }

    public boolean create(String key, String value) throws IOException {
        inputValidor.validateKey(key);
        inputValidor.validateValue(value);

        lock.lock();
        try {
            Path file = key2file(key);
            if (Files.exists(file)) {
                return false;
            }
            atomicWrite(key, value);
        } finally {
            lock.unlock();
        }

        return true;
    }

    public void update(String key, String value) throws NoSuchElementException, IOException {
        inputValidor.validateKey(key);
        inputValidor.validateValue(value);

        lock.lock();
        try {
            Path file = key2file(key);
            if (!Files.exists(file)) {
                throw new NoSuchElementException();
            }
            atomicWrite(key, value);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void upsert(String key, String value) throws IOException {
        inputValidor.validateKey(key);
        inputValidor.validateValue(value);

        lock.lock();
        try {
            atomicWrite(key, value);
        } finally {
           lock.unlock();
        }
    }

    @Override
    public void delete(String key) throws IOException {
        inputValidor.validateKey(key);

        lock.lock();
        try {
            Files.deleteIfExists(key2file(key));
        } finally {
            lock.unlock();
        }
    }

    private Path key2file(String key) throws InvalidPathException {
        return directory.resolve(key + ".txt");
    }

    private void atomicWrite(String key, String value) throws IOException {
        Path tempFile = Files.createTempFile(directory, "draft-", ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(tempFile, StandardOpenOption.WRITE)) {
                ByteBuffer buf = StandardCharsets.UTF_8.encode(value);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            Files.move(tempFile, key2file(key), StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(tempFile);
            throw e;
        }
    }

}
