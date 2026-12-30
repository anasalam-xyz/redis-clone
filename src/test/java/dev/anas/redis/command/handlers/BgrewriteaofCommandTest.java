package dev.anas.redis.command.handlers;

import static dev.anas.redis.testsupport.Support.cmd;
import static dev.anas.redis.testsupport.Support.dispatcher;
import static dev.anas.redis.testsupport.Support.readAof;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.persistence.AofWriter;
import dev.anas.redis.protocol.Reply;
import dev.anas.redis.store.Store;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BgrewriteaofCommandTest {
    @TempDir
    Path dir;

    private Path file;
    private Store store;

    @BeforeEach
    void setUp() {
        file = dir.resolve("bg.aof");
        store = new Store();
    }

    private Dispatcher wired(AofWriter aof) {
        Dispatcher d = dispatcher(store, aof);
        d.register("bgrewriteaof", new BgrewriteaofCommand(d, store));
        return d;
    }

    @Test
    void compactsTheLogAndRepliesOk() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = wired(aof);
            for (int i = 1; i <= 20; i++) {
                d.dispatch(cmd("SET", "a", Integer.toString(i)));
            }
            aof.fsync();
            assertEquals(20, readAof(file).size());

            Reply reply = d.dispatch(cmd("BGREWRITEAOF"));

            assertInstanceOf(Reply.SimpleString.class, reply);
            assertEquals(List.of(List.of("SET", "a", "20")), readAof(file));
        }
    }

    @Test
    void canBeRunTwiceInARow() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = wired(aof);
            d.dispatch(cmd("SET", "a", "1"));

            assertInstanceOf(Reply.SimpleString.class, d.dispatch(cmd("BGREWRITEAOF")));
            assertInstanceOf(Reply.SimpleString.class, d.dispatch(cmd("BGREWRITEAOF")));

            assertEquals(List.of(List.of("SET", "a", "1")), readAof(file));
        }
    }

    @Test
    void writesAfterTheRewriteLandInTheNewFile() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = wired(aof);
            d.dispatch(cmd("SET", "a", "1"));
            d.dispatch(cmd("BGREWRITEAOF"));

            d.dispatch(cmd("SET", "b", "2"));
            aof.fsync();

            // The rewrite command itself must not be in the log, or every restart would rewrite again.
            assertEquals(List.of(List.of("SET", "a", "1"), List.of("SET", "b", "2")), readAof(file));
        }
    }

    @Test
    void repliesWithAnErrorWhenAofIsOff() {
        Dispatcher d = wired(null);

        assertInstanceOf(Reply.Error.class, d.dispatch(cmd("BGREWRITEAOF")));
    }

    @Test
    void repliesWithAnErrorOnExtraArgumentsAndLeavesTheLogAlone() throws Exception {
        try (AofWriter aof = new AofWriter(file.toString())) {
            Dispatcher d = wired(aof);
            d.dispatch(cmd("SET", "a", "1"));
            d.dispatch(cmd("SET", "a", "2"));
            aof.fsync();

            Reply reply = d.dispatch(cmd("BGREWRITEAOF", "now"));

            assertInstanceOf(Reply.Error.class, reply);
            assertEquals(2, readAof(file).size());   // not compacted
        }
    }

    @Test
    void isNotAWriteCommandSoItIsNeverLoggedAndNeverDeadlocksOnTheWriteLock() {
        Dispatcher d = dispatcher(store, null);

        assertFalse(new BgrewriteaofCommand(d, store).isWrite());
    }
}