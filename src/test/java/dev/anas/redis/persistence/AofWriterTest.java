package dev.anas.redis.persistence;

import static dev.anas.redis.testsupport.Support.cmd;
import static dev.anas.redis.testsupport.Support.readAof;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AofWriterTest {
    @TempDir
    Path dir;

    private Path file;

    @BeforeEach
    void setUp() {
        file = dir.resolve("test.aof");
    }

    private static Iterator<byte[][]> snapshot(byte[][]... commands) {
        return List.of(commands).iterator();
    }

    private Path tempRewriteFile() {
        return file.resolveSibling(file.getFileName() + ".rewrite");
    }

    // ---------- append / fsync ----------

    @Test
    void appendedCommandsCanBeParsedBackAfterFsync() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            w.append(cmd("SET", "a", "1"));
            w.append(cmd("DEL", "a"));
            w.fsync();

            assertEquals(List.of(List.of("SET", "a", "1"), List.of("DEL", "a")), readAof(file));
        }
    }

    @Test
    void closeFlushesWhatIsStillBuffered() throws Exception {
        AofWriter w = new AofWriter(file.toString());
        w.append(cmd("SET", "a", "1"));
        w.close();

        assertEquals(List.of(List.of("SET", "a", "1")), readAof(file));
    }

    @Test
    void parentDirectoriesAreCreated() throws Exception {
        Path nested = dir.resolve("a/b/c/nested.aof");

        try (AofWriter w = new AofWriter(nested.toString())) {
            assertTrue(Files.exists(nested));
        }
    }

    @Test
    void anExistingFileIsAppendedToNotTruncated() throws Exception {
        try (AofWriter first = new AofWriter(file.toString())) {
            first.append(cmd("SET", "a", "1"));
        }
        try (AofWriter second = new AofWriter(file.toString())) {
            second.append(cmd("SET", "b", "2"));
        }

        assertEquals(List.of(List.of("SET", "a", "1"), List.of("SET", "b", "2")), readAof(file));
    }

    @Test
    void concurrentAppendsAreNeverInterleaved() throws Exception {
        int threads = 8;
        int perThread = 500;
        try (AofWriter w = new AofWriter(file.toString())) {
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int id = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        try {
                            w.append(cmd("SET", "k" + id + "-" + i, "v" + i));
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            pool.shutdown();
            w.fsync();

            List<List<String>> commands = readAof(file);   // throws if any command is corrupt
            assertEquals(threads * perThread, commands.size());
            Set<String> keys = new HashSet<>();
            for (List<String> c : commands) {
                assertEquals(3, c.size());
                assertEquals("SET", c.get(0));
                String key = c.get(1);
                assertEquals("v" + key.substring(key.indexOf('-') + 1), c.get(2));
                keys.add(key);
            }
            assertEquals(threads * perThread, keys.size());
        }
    }

    // ---------- shouldRewrite ----------

    @Test
    void smallLogDoesNotNeedARewrite() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            w.append(cmd("SET", "a", "1"));
            w.fsync();

            assertFalse(w.shouldRewrite());
        }
    }

    @Test
    void aBigLogFoundAtStartupIsEligibleRightAway() throws Exception {
        // 65 MiB (sparse), just over the 64 MiB floor. baseSize starts at 0, so a bloated
        // log left by an older version gets compacted on the first check instead of
        // waiting for it to double again.
        try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
            f.setLength(65L * 1024 * 1024);
        }

        try (AofWriter w = new AofWriter(file.toString())) {
            assertTrue(w.shouldRewrite());

            w.rewrite(snapshot(cmd("SET", "a", "1")));

            assertFalse(w.shouldRewrite());   // baseSize now matches the compact file
            assertEquals(List.of(List.of("SET", "a", "1")), readAof(file));
        }
    }

    // ---------- rewrite ----------

    @Test
    void rewriteReplacesTheLogAndLaterAppendsGoToTheNewFile() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            w.append(cmd("SET", "a", "1"));
            w.append(cmd("SET", "a", "2"));
            w.append(cmd("SET", "a", "3"));
            w.fsync();

            w.rewrite(snapshot(cmd("SET", "a", "3")));

            assertEquals(List.of(List.of("SET", "a", "3")), readAof(file));
            assertFalse(Files.exists(tempRewriteFile()), "temp file must be gone after the swap");

            w.append(cmd("SET", "b", "1"));
            w.fsync();

            assertEquals(List.of(List.of("SET", "a", "3"), List.of("SET", "b", "1")), readAof(file));
        }
    }

    @Test
    void rewriteWithAnEmptySnapshotLeavesAnEmptyButUsableLog() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            w.append(cmd("SET", "a", "1"));
            w.fsync();

            w.rewrite(snapshot());

            assertEquals(0L, Files.size(file));

            w.append(cmd("SET", "b", "1"));
            w.fsync();
            assertEquals(List.of(List.of("SET", "b", "1")), readAof(file));
        }
    }

    @Test
    void aFailedRewriteKeepsTheOldLogAndTheWriterKeepsWorking() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            w.append(cmd("SET", "a", "1"));
            w.fsync();

            Iterator<byte[][]> exploding = new Iterator<>() {
                private int served = 0;

                @Override
                public boolean hasNext() {
                    return true;
                }

                @Override
                public byte[][] next() {
                    if (served++ == 0) {
                        return cmd("SET", "partial", "x");
                    }
                    throw new IllegalStateException("boom");
                }
            };

            assertThrows(IllegalStateException.class, () -> w.rewrite(exploding));

            assertEquals(List.of(List.of("SET", "a", "1")), readAof(file));   // old log untouched

            w.append(cmd("SET", "b", "2"));
            w.fsync();
            assertEquals(List.of(List.of("SET", "a", "1"), List.of("SET", "b", "2")), readAof(file));
        }
    }

    @Test
    void snapshotIteratorIsReadLazilyInOrder() throws Exception {
        try (AofWriter w = new AofWriter(file.toString())) {
            List<String> served = new ArrayList<>();
            Iterator<byte[][]> it = new Iterator<>() {
                private int i = 0;

                @Override
                public boolean hasNext() {
                    return i < 3;
                }

                @Override
                public byte[][] next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    served.add("k" + i);
                    return cmd("SET", "k" + i, "v" + i++);
                }
            };

            w.rewrite(it);

            assertEquals(List.of("k0", "k1", "k2"), served);
            assertEquals(
                    List.of(List.of("SET", "k0", "v0"), List.of("SET", "k1", "v1"), List.of("SET", "k2", "v2")),
                    readAof(file));
        }
    }
}