package dev.anas.redis.store;

import static dev.anas.redis.testsupport.Support.b;
import static dev.anas.redis.testsupport.Support.s;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Values are 50 bytes and the limit is 100, so a store holds two keys at a time. */
class StoreEvictionTest {
    private static final String V = "x".repeat(50);

    private Store store;
    private List<String> evicted;

    @BeforeEach
    void setUp() {
        store = new Store(100);
        evicted = new ArrayList<>();
        store.setEvictionListener(key -> evicted.add(s(key)));
    }

    private void put(String key, String value) {
        store.set(b(key), new Value.StringValue(b(value)), 0L);
    }

    @Test
    void listenerIsToldWhichKeyWasEvicted() {
        put("k1", V);
        put("k2", V);
        put("k3", V);

        assertEquals(List.of("k1"), evicted);
        assertNull(store.get(b("k1")));
        assertNotNull(store.get(b("k2")));
        assertNotNull(store.get(b("k3")));
    }

    @Test
    void aReadProtectsAKeyFromEviction() {
        put("k1", V);
        put("k2", V);
        store.get(b("k1"));   // k1 is now more recent than k2
        put("k3", V);

        assertEquals(List.of("k2"), evicted);
        assertNotNull(store.get(b("k1")));
        assertNull(store.get(b("k2")));
    }

    @Test
    void aValueBiggerThanTheLimitEvictsItself() {
        put("big", "y".repeat(200));

        assertEquals(List.of("big"), evicted);
        assertEquals(0, store.size());
    }

    @Test
    void pausedStoreNeitherEvictsNorNotifies() {
        store.setEvictionPaused(true);
        put("k1", V);
        put("k2", V);
        put("k3", V);

        assertEquals(3, store.size());
        assertTrue(evicted.isEmpty());
    }

    @Test
    void afterUnpausingTheNextWriteEvictsDownToTheLimit() {
        store.setEvictionPaused(true);
        put("k1", V);
        put("k2", V);
        put("k3", V);
        store.setEvictionPaused(false);

        put("k4", V);   // 200 bytes in the store now, so two keys have to go

        assertEquals(List.of("k1", "k2"), evicted);
        assertEquals(2, store.size());
    }

    @Test
    void storeWithoutALimitNeverEvicts() {
        Store unlimited = new Store();
        List<String> seen = new ArrayList<>();
        unlimited.setEvictionListener(key -> seen.add(s(key)));

        for (int i = 0; i < 50; i++) {
            unlimited.set(b("k" + i), new Value.StringValue(b(V)), 0L);
        }

        assertEquals(50, unlimited.size());
        assertTrue(seen.isEmpty());
    }

    @Test
    void evictionWorksWithoutAListener() {
        Store quiet = new Store(100);

        quiet.set(b("k1"), new Value.StringValue(b(V)), 0L);
        quiet.set(b("k2"), new Value.StringValue(b(V)), 0L);
        quiet.set(b("k3"), new Value.StringValue(b(V)), 0L);

        assertEquals(2, quiet.size());
    }
}