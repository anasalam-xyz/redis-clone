package dev.anas.redis.command;

import static dev.anas.redis.testsupport.Support.b;
import static dev.anas.redis.testsupport.Support.cmd;
import static dev.anas.redis.testsupport.Support.dispatcher;
import static dev.anas.redis.testsupport.Support.readAof;
import static dev.anas.redis.testsupport.Support.str;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.anas.redis.persistence.AofLoader;
import dev.anas.redis.persistence.AofWriter;
import dev.anas.redis.protocol.Reply;
import dev.anas.redis.store.Store;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DispatcherAofTest {
    /** 50-byte values against a 100-byte limit: a limited store holds two keys. */
    private static final String V = "x".repeat(50);

    @TempDir
    Path dir;

    private Path file;

    @BeforeEach
    void setUp() {
        file = dir.resolve("d.aof");
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** SET k1, SET k2, read k1, SET k3 on a 100-byte store: k2 is the LRU victim. */
    private void runEvictionScenario() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Store live = new Store(100);
            Dispatcher d = dispatcher(live, aof);
            live.setEvictionListener(d::onEvicted);

            d.dispatch(cmd("SET", "k1", V));
            d.dispatch(cmd("SET", "k2", V));
            live.get(b("k1"));
            d.dispatch(cmd("SET", "k3", V));
            aof.fsync();
        }
    }

    // ---------- what gets logged ----------

    @Test
    void relativeExpiriesAreLoggedAsAbsoluteTimes() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(new Store(), aof);

            d.dispatch(cmd("SET", "k", "v", "EX", "100"));
            d.dispatch(cmd("EXPIRE", "k", "200"));
            aof.fsync();

            List<List<String>> log = readAof(file);
            assertEquals(2, log.size());
            assertEquals(List.of("SET", "k", "v", "PXAT"), log.get(0).subList(0, 4));
            assertTrue(log.get(0).get(4).matches("\\d{13}"), "PXAT should be epoch millis");
            assertEquals(List.of("PEXPIREAT", "k"), log.get(1).subList(0, 2));
            assertTrue(log.get(1).get(2).matches("\\d{13}"), "PEXPIREAT should be epoch millis");
        }
    }

    @Test
    void readsAndFailedCommandsAreNotLogged() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(new Store(), aof);

            d.dispatch(cmd("SET", "k", "v"));
            d.dispatch(cmd("GET", "k"));
            assertInstanceOf(Reply.Error.class, d.dispatch(cmd("NOPE")));
            assertInstanceOf(Reply.Error.class, d.dispatch(cmd("SET")));   // wrong arity
            aof.fsync();

            assertEquals(List.of(List.of("SET", "k", "v")), readAof(file));
        }
    }

    @Test
    void dispatchWithoutAofDoesNotLog() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Store store = new Store();
            Dispatcher d = dispatcher(store, aof);

            d.dispatchWithoutAof(cmd("SET", "k", "v"));
            aof.fsync();

            assertEquals("v", str(store, "k"));
            assertTrue(readAof(file).isEmpty());
        }
    }

    // ---------- rewriteAof ----------

    @Test
    void rewriteDoesNothingWhenAofIsDisabled() throws Exception {
        Store store = new Store();
        Dispatcher d = dispatcher(store, null);

        assertFalse(d.aofEnabled());
        assertFalse(d.rewriteAof(store::snapshotAsCommands));
    }

    @Test
    void rewriteCompactsTheLogToTheCurrentState() throws Exception {
        Store store = new Store();
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(store, aof);
            assertTrue(d.aofEnabled());
            for (int i = 1; i <= 50; i++) {
                d.dispatch(cmd("SET", "a", Integer.toString(i)));
            }
            aof.fsync();
            assertEquals(50, readAof(file).size());

            assertTrue(d.rewriteAof(store::snapshotAsCommands));

            assertEquals(List.of(List.of("SET", "a", "50")), readAof(file));
        }
    }

    @Test
    void aSecondRewriteWhileOneIsRunningIsRefused() throws Exception {
        Store store = new Store();
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(store, aof);
            d.dispatch(cmd("SET", "a", "1"));

            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread first = new Thread(() -> {
                try {
                    d.rewriteAof(() -> {
                        entered.countDown();
                        awaitQuietly(release);   // hold the rewrite open
                        return store.snapshotAsCommands();
                    });
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            first.start();
            assertTrue(entered.await(10, TimeUnit.SECONDS));

            assertFalse(d.rewriteAof(store::snapshotAsCommands), "should be refused, not queued");

            release.countDown();
            first.join(10_000);
            assertTrue(d.rewriteAof(store::snapshotAsCommands), "free again once the first finished");
        }
    }

    @Test
    void writesRacingWithRewritesAreNeverLost() throws Exception {
        int threads = 4;
        int perThread = 2000;
        Store live = new Store();
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(live, aof);
            ExecutorService pool = Executors.newFixedThreadPool(threads + 1);
            AtomicBoolean writersDone = new AtomicBoolean(false);
            AtomicInteger rewrites = new AtomicInteger();

            List<Future<Void>> writers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int id = t;
                writers.add(pool.submit((Callable<Void>) () -> {
                    for (int i = 0; i < perThread; i++) {
                        d.dispatch(cmd("SET", "k" + id + "-" + i, "v" + i));
                    }
                    return null;
                }));
            }
            Future<Void> rewriter = pool.submit((Callable<Void>) () -> {
                do {
                    if (d.rewriteAof(live::snapshotAsCommands)) {
                        rewrites.incrementAndGet();
                    }
                    Thread.sleep(1);
                } while (!writersDone.get());
                return null;
            });

            for (Future<Void> f : writers) {
                f.get(60, TimeUnit.SECONDS);
            }
            writersDone.set(true);
            rewriter.get(60, TimeUnit.SECONDS);
            pool.shutdown();
            aof.fsync();

            assertTrue(rewrites.get() >= 1, "the rewriter never ran");
            Store replayed = new Store();
            AofLoader.replay(file.toString(), dispatcher(replayed, null));
            for (int t = 0; t < threads; t++) {
                for (int i = 0; i < perThread; i++) {
                    assertEquals("v" + i, str(replayed, "k" + t + "-" + i), "lost k" + t + "-" + i);
                }
            }
        }
    }

    // ---------- evictions ----------

    @Test
    void anEvictionIsLoggedAsDelAfterTheCommandThatCausedIt() throws Exception {
        runEvictionScenario();

        assertEquals(
                List.of(
                        List.of("SET", "k1", V),
                        List.of("SET", "k2", V),
                        List.of("SET", "k3", V),
                        List.of("DEL", "k2")),
                readAof(file));
    }

    @Test
    void aKeyThatEvictsItselfIsLoggedAsSetThenDel() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Store live = new Store(100);
            Dispatcher d = dispatcher(live, aof);
            live.setEvictionListener(d::onEvicted);
            String big = "y".repeat(200);

            d.dispatch(cmd("SET", "big", big));
            aof.fsync();

            // DEL has to come after SET, or replay would bring the key back.
            assertEquals(List.of(List.of("SET", "big", big), List.of("DEL", "big")), readAof(file));

            Store replayed = new Store(100);
            replayed.setEvictionPaused(true);
            AofLoader.replay(file.toString(), dispatcher(replayed, null));
            assertNull(str(replayed, "big"));
        }
    }

    @Test
    void evictionNotificationsOutsideAWriteAreIgnored() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = dispatcher(new Store(), aof);

            d.onEvicted(b("ghost"));   // not inside a logged write, so there is nothing to record
            aof.fsync();
            assertTrue(readAof(file).isEmpty());

            d.dispatch(cmd("SET", "a", "1"));   // and the ghost must not tag along later
            aof.fsync();
            assertEquals(List.of(List.of("SET", "a", "1")), readAof(file));
        }
    }

    @Test
    void evictionNotificationsAreHarmlessWhenAofIsDisabled() {
        Dispatcher d = dispatcher(new Store(), null);

        d.onEvicted(b("ghost"));
    }

    @Test
    void replayWithEvictionPausedRebuildsTheSameKeysTheLiveStoreKept() throws Exception {
        runEvictionScenario();

        Store replayed = new Store(100);
        replayed.setEvictionPaused(true);
        AofLoader.replay(file.toString(), dispatcher(replayed, null));
        replayed.setEvictionPaused(false);

        assertEquals(V, str(replayed, "k1"));
        assertNull(str(replayed, "k2"));
        assertEquals(V, str(replayed, "k3"));
    }

    @Test
    void replayWithoutThePauseWouldEvictTheWrongKey() throws Exception {
        // Documents why the pause exists: replay never sees the read of k1, so left to
        // its own devices it evicts k1 (the oldest write) instead of k2.
        runEvictionScenario();

        Store replayed = new Store(100);
        AofLoader.replay(file.toString(), dispatcher(replayed, null));

        assertNull(str(replayed, "k1"));
    }
}