package dev.anas.redis.command.handlers;

import static dev.anas.redis.testsupport.Support.cmd;
import static dev.anas.redis.testsupport.Support.strs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.anas.redis.store.Store;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Relative expiries must be logged as absolute times, or every restart restarts the clock. */
class ToAofArgsTest {
    private final Store store = new Store();
    private final SetCommand set = new SetCommand(store);
    private final ExpireCommand expire = new ExpireCommand(store);
    private final PexpireCommand pexpire = new PexpireCommand(store);

    // ---------- SET ----------

    @Test
    void setEx_isLoggedAsAbsolutePxat() {
        long before = System.currentTimeMillis();
        List<String> out = strs(set.toAofArgs(cmd("SET", "k", "v", "EX", "100")));
        long after = System.currentTimeMillis();

        assertEquals(List.of("SET", "k", "v", "PXAT"), out.subList(0, 4));
        assertEquals(5, out.size());
        long at = Long.parseLong(out.get(4));
        assertTrue(at >= before + 100_000 && at <= after + 100_000, "got " + at);
    }

    @Test
    void setPx_isLoggedAsAbsolutePxat() {
        long before = System.currentTimeMillis();
        List<String> out = strs(set.toAofArgs(cmd("SET", "k", "v", "PX", "5000")));
        long after = System.currentTimeMillis();

        assertEquals(List.of("SET", "k", "v", "PXAT"), out.subList(0, 4));
        long at = Long.parseLong(out.get(4));
        assertTrue(at >= before + 5_000 && at <= after + 5_000, "got " + at);
    }

    @Test
    void setExat_isConvertedFromSecondsToMillis() {
        List<String> out = strs(set.toAofArgs(cmd("SET", "k", "v", "EXAT", "2000000000")));

        assertEquals(List.of("SET", "k", "v", "PXAT", "2000000000000"), out);
    }

    @Test
    void setPxat_isAlreadyAbsoluteAndStaysAsIs() {
        List<String> out = strs(set.toAofArgs(cmd("SET", "k", "v", "PXAT", "2000000000123")));

        assertEquals(List.of("SET", "k", "v", "PXAT", "2000000000123"), out);
    }

    @Test
    void setOptionNamesAreCaseInsensitive() {
        List<String> out = strs(set.toAofArgs(cmd("SET", "k", "v", "ex", "10")));

        assertEquals("PXAT", out.get(3));
        assertEquals(5, out.size());
    }

    @Test
    void setKeepsNxAndXxNextToTheConvertedExpiry() {
        List<String> nxFirst = strs(set.toAofArgs(cmd("SET", "k", "v", "NX", "EX", "10")));
        assertEquals(List.of("SET", "k", "v", "NX", "PXAT"), nxFirst.subList(0, 5));
        assertEquals(6, nxFirst.size());

        List<String> xxLast = strs(set.toAofArgs(cmd("SET", "k", "v", "EX", "10", "XX")));
        assertEquals(List.of("SET", "k", "v", "PXAT"), xxLast.subList(0, 4));
        assertEquals("XX", xxLast.get(5));
        assertEquals(6, xxLast.size());
    }

    @Test
    void setWithoutOptionsIsLoggedUnchanged() {
        assertEquals(List.of("SET", "k", "v"), strs(set.toAofArgs(cmd("SET", "k", "v"))));
    }

    @Test
    void setNeverMutatesTheArraysTheClientSent() {
        byte[][] original = cmd("SET", "k", "v", "EX", "100");
        List<String> before = strs(original);

        set.toAofArgs(original);

        assertEquals(before, strs(original));
    }

    // ---------- EXPIRE / PEXPIRE ----------

    @Test
    void expire_isLoggedAsAbsolutePexpireat() {
        long before = System.currentTimeMillis();
        List<String> out = strs(expire.toAofArgs(cmd("EXPIRE", "k", "100")));
        long after = System.currentTimeMillis();

        assertEquals(List.of("PEXPIREAT", "k"), out.subList(0, 2));
        assertEquals(3, out.size());
        long at = Long.parseLong(out.get(2));
        assertTrue(at >= before + 100_000 && at <= after + 100_000, "got " + at);
    }

    @Test
    void expireWithZeroOrNegativeSecondsStaysAsIsBecauseItMeansDeleteNow() {
        assertEquals(List.of("EXPIRE", "k", "0"), strs(expire.toAofArgs(cmd("EXPIRE", "k", "0"))));
        assertEquals(List.of("EXPIRE", "k", "-5"), strs(expire.toAofArgs(cmd("EXPIRE", "k", "-5"))));
    }

    @Test
    void pexpire_isLoggedAsAbsolutePexpireat() {
        long before = System.currentTimeMillis();
        List<String> out = strs(pexpire.toAofArgs(cmd("PEXPIRE", "k", "5000")));
        long after = System.currentTimeMillis();

        assertEquals(List.of("PEXPIREAT", "k"), out.subList(0, 2));
        long at = Long.parseLong(out.get(2));
        assertTrue(at >= before + 5_000 && at <= after + 5_000, "got " + at);
    }

    @Test
    void pexpireWithZeroOrNegativeMillisStaysAsIs() {
        assertEquals(List.of("PEXPIRE", "k", "0"), strs(pexpire.toAofArgs(cmd("PEXPIRE", "k", "0"))));
        assertEquals(List.of("PEXPIRE", "k", "-1"), strs(pexpire.toAofArgs(cmd("PEXPIRE", "k", "-1"))));
    }

    // ---------- default hook ----------

    @Test
    void commandsThatDoNotOverrideTheHookAreLoggedAsReceived() {
        byte[][] args = cmd("GET", "k");

        assertSame(args, new GetCommand(store).toAofArgs(args));
    }
}