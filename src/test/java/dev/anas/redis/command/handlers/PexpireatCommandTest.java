package dev.anas.redis.command.handlers;

import static dev.anas.redis.testsupport.Support.b;
import static dev.anas.redis.testsupport.Support.cmd;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.anas.redis.protocol.Reply;
import dev.anas.redis.store.Store;
import dev.anas.redis.store.Value;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PexpireatCommandTest {
    private Store store;
    private PexpireatCommand command;

    @BeforeEach
    void setUp() {
        store = new Store();
        command = new PexpireatCommand(store);
        store.set(b("k"), new Value.StringValue(b("v")), 0L);
    }

    @Test
    void futureTimestampIsStoredAsIsNotAddedToTheClock() {
        // Regression: this used to compute now + timestamp, which doubled every TTL on replay.
        long at = System.currentTimeMillis() + 100_000;

        Reply reply = command.execute(cmd("k", Long.toString(at)));

        assertInstanceOf(Reply.Integer.class, reply);
        assertEquals(at, store.getExpiry(b("k")));
    }

    @Test
    void timestampInThePastDeletesTheKey() {
        long at = System.currentTimeMillis() - 1_000;

        Reply reply = command.execute(cmd("k", Long.toString(at)));

        assertInstanceOf(Reply.Integer.class, reply);
        assertNull(store.get(b("k")));
    }

    @Test
    void missingKeyIsLeftAloneAndOtherKeysAreUntouched() {
        long at = System.currentTimeMillis() + 100_000;

        Reply reply = command.execute(cmd("nope", Long.toString(at)));

        assertInstanceOf(Reply.Integer.class, reply);
        assertNull(store.get(b("nope")));
        assertNotNull(store.get(b("k")));
        assertEquals(0L, store.getExpiry(b("k")));
    }

    @Test
    void nonNumericTimestampIsAnErrorAndChangesNothing() {
        Reply reply = command.execute(cmd("k", "soon"));

        assertInstanceOf(Reply.Error.class, reply);
        assertEquals(0L, store.getExpiry(b("k")));
    }

    @Test
    void wrongNumberOfArgumentsIsAnError() {
        assertInstanceOf(Reply.Error.class, command.execute(cmd("k")));
        assertInstanceOf(Reply.Error.class, command.execute(cmd("k", "1", "2")));
        assertInstanceOf(Reply.Error.class, command.execute(cmd()));
    }

    @Test
    void isAWriteCommandSoItGetsLogged() {
        assertTrue(command.isWrite());
    }
}   