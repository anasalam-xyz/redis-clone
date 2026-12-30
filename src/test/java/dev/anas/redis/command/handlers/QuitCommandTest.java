package dev.anas.redis.command.handlers;

import dev.anas.redis.protocol.Reply;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class QuitCommandTest {

    @Test
    void returnsOk() {
        Reply r = new QuitCommand().execute(new byte[0][]);
        assertInstanceOf(Reply.SimpleString.class, r);
        assertEquals("OK", ((Reply.SimpleString) r).s());
    }

    @Test
    void wrongArityReturnsError() {
        QuitCommand cmd = new QuitCommand();
        assertInstanceOf(Reply.Error.class, cmd.execute(new byte[][] { new byte[] { 'x' } }));
    }

    @Test
    void isNotWrite() {
        assertFalse(new QuitCommand().isWrite());
    }
}
