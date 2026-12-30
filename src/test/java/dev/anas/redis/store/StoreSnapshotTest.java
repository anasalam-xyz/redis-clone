package dev.anas.redis.store;

import static dev.anas.redis.testsupport.Support.b;
import static dev.anas.redis.testsupport.Support.dispatcher;
import static dev.anas.redis.testsupport.Support.drain;
import static dev.anas.redis.testsupport.Support.elems;
import static dev.anas.redis.testsupport.Support.hash;
import static dev.anas.redis.testsupport.Support.list;
import static dev.anas.redis.testsupport.Support.pairs;
import static dev.anas.redis.testsupport.Support.str;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.anas.redis.command.Dispatcher;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** The snapshot is what a rewrite writes, so it must be able to rebuild the store exactly. */
class StoreSnapshotTest {

    @Test
    void emptyStoreProducesNoCommands() {
        Iterator<byte[][]> it = new Store().snapshotAsCommands();

        assertFalse(it.hasNext());
        assertThrows(NoSuchElementException.class, it::next);
    }

    @Test
    void stringBecomesSet() {
        Store store = new Store();
        store.set(b("k"), new Value.StringValue(b("v")), 0L);

        assertEquals(List.of(List.of("SET", "k", "v")), drain(store.snapshotAsCommands()));
    }

    @Test
    void stringWithTtlGetsAnAbsolutePexpireatRightAfterIt() {
        Store store = new Store();
        long at = System.currentTimeMillis() + 60_000;
        store.set(b("k"), new Value.StringValue(b("v")), at);

        assertEquals(
                List.of(List.of("SET", "k", "v"), List.of("PEXPIREAT", "k", Long.toString(at))),
                drain(store.snapshotAsCommands()));
    }

    @Test
    void rightPushedListIsEmittedHeadToTail() {
        Store store = new Store();
        store.listPushAll(b("l"), new byte[][] { b("a"), b("b"), b("c") }, false);

        assertEquals(List.of(List.of("RPUSH", "l", "a", "b", "c")), drain(store.snapshotAsCommands()));
    }

    @Test
    void leftPushedListKeepsItsOrderToo() {
        Store store = new Store();
        // LPUSH a b c leaves the list as c, b, a
        store.listPushAll(b("l"), new byte[][] { b("a"), b("b"), b("c") }, true);

        assertEquals(List.of(List.of("RPUSH", "l", "c", "b", "a")), drain(store.snapshotAsCommands()));
    }

    @Test
    void bigListIsSplitIntoSmallCommandsWithoutLosingOrder() {
        Store store = new Store();
        store.listPushAll(b("l"), elems(150), false);

        List<List<String>> commands = drain(store.snapshotAsCommands());

        assertTrue(commands.size() >= 2, "expected the list to be chunked");
        List<String> rebuilt = new ArrayList<>();
        for (List<String> c : commands) {
            assertEquals("RPUSH", c.get(0));
            assertEquals("l", c.get(1));
            assertTrue(c.size() <= 2 + 64, "chunk too large: " + c.size());
            rebuilt.addAll(c.subList(2, c.size()));
        }
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 150; i++) {
            expected.add("e" + i);
        }
        assertEquals(expected, rebuilt);
    }

    @Test
    void hashBecomesHsetWithEveryField() {
        Store store = new Store();
        store.hashSet(b("h"), new byte[][] { b("f1"), b("v1"), b("f2"), b("v2") });

        List<List<String>> commands = drain(store.snapshotAsCommands());

        assertEquals(1, commands.size());
        List<String> c = commands.get(0);
        assertEquals(List.of("HSET", "h"), c.subList(0, 2));
        TreeMap<String, String> fields = new TreeMap<>();
        for (int i = 2; i < c.size(); i += 2) {
            fields.put(c.get(i), c.get(i + 1));
        }
        assertEquals(new TreeMap<>(java.util.Map.of("f1", "v1", "f2", "v2")), fields);
    }

    @Test
    void bigHashIsSplitAndKeepsEveryFieldAsACompletePair() {
        Store store = new Store();
        store.hashSet(b("h"), pairs(150));

        List<List<String>> commands = drain(store.snapshotAsCommands());

        assertTrue(commands.size() >= 2, "expected the hash to be chunked");
        TreeMap<String, String> fields = new TreeMap<>();
        for (List<String> c : commands) {
            assertEquals("HSET", c.get(0));
            assertEquals("h", c.get(1));
            assertEquals(0, (c.size() - 2) % 2, "field without a value");
            assertTrue(c.size() <= 2 + 64 * 2, "chunk too large: " + c.size());
            for (int i = 2; i < c.size(); i += 2) {
                fields.put(c.get(i), c.get(i + 1));
            }
        }
        assertEquals(150, fields.size());
        for (int i = 0; i < 150; i++) {
            assertEquals("v" + i, fields.get("f" + i));
        }
    }

    @Test
    void alreadyExpiredEntriesAreLeftOutOfTheRewrite() {
        Store store = new Store();
        store.set(b("dead"), new Value.StringValue(b("x")), System.currentTimeMillis() - 1_000);
        store.set(b("alive"), new Value.StringValue(b("y")), 0L);

        assertEquals(List.of(List.of("SET", "alive", "y")), drain(store.snapshotAsCommands()));
    }

    @Test
    void replayingTheSnapshotRebuildsTheSameStore() {
        Store src = new Store();
        long at = System.currentTimeMillis() + 3_600_000;
        src.set(b("s1"), new Value.StringValue(b("one")), 0L);
        src.set(b("s2"), new Value.StringValue(b("two")), at);
        src.listPushAll(b("l"), elems(150), false);
        src.hashSet(b("h"), pairs(70));
        src.setExpiry(b("l"), at + 1);

        Store dst = new Store();
        Dispatcher replay = dispatcher(dst, null);
        Iterator<byte[][]> it = src.snapshotAsCommands();
        while (it.hasNext()) {
            replay.dispatchWithoutAof(it.next());
        }

        assertEquals("one", str(dst, "s1"));
        assertEquals(0L, dst.getExpiry(b("s1")));
        assertEquals("two", str(dst, "s2"));
        assertEquals(at, dst.getExpiry(b("s2")));
        assertEquals(list(src, "l"), list(dst, "l"));
        assertEquals(at + 1, dst.getExpiry(b("l")));
        assertEquals(hash(src, "h"), hash(dst, "h"));
    }
}