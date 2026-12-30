package dev.anas.redis.command.handlers;

import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.protocol.Reply;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CommandCommandTest {
    private Dispatcher dispatcher;
    private CommandCommand command;

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    @BeforeEach
    void setUp() {
        dispatcher = new Dispatcher();
        dispatcher.register("ping", new PingCommand());
        dispatcher.register("echo", new EchoCommand());
        command = new CommandCommand(dispatcher);
        dispatcher.register("command", command);
    }

    @Test
    void noArgsReturnsEmptyArray() {
        Reply r = command.execute(new byte[0][]);
        assertEquals(new Reply.Array(List.of()), r);
    }

    @Test
    void docsReturnsEmptyArray() {
        Reply r = command.execute(new byte[][] { b("DOCS") });
        assertEquals(new Reply.Array(List.of()), r);
    }

    @Test
    void countReturnsNumberOfRegisteredCommands() {
        Reply r = command.execute(new byte[][] { b("COUNT") });
        assertEquals(new Reply.Integer(3L), r);
    }

    @Test
    void listReturnsSortedCommandNames() {
        Reply r = command.execute(new byte[][] { b("list") });
        Reply.Array arr = assertInstanceOf(Reply.Array.class, r);
        List<String> names = arr.items().stream()
                .map(i -> new String(((Reply.BulkString) i).data(), StandardCharsets.US_ASCII))
                .toList();
        assertEquals(List.of("command", "echo", "ping"), names);
    }

    @Test
    void infoReturnsNullsForRequestedNames() {
        Reply r = command.execute(new byte[][] { b("INFO"), b("ping"), b("nope") });
        Reply.Array arr = assertInstanceOf(Reply.Array.class, r);
        assertEquals(List.of(new Reply.Null(), new Reply.Null()), arr.items());
    }

    @Test
    void unknownSubcommandReturnsError() {
        assertInstanceOf(Reply.Error.class, command.execute(new byte[][] { b("bogus") }));
    }

    @Test
    void countAndListRejectExtraArgs() {
        assertInstanceOf(Reply.Error.class, command.execute(new byte[][] { b("COUNT"), b("x") }));
        assertInstanceOf(Reply.Error.class, command.execute(new byte[][] { b("LIST"), b("x") }));
    }

    @Test
    void isNotWrite() {
        assertFalse(command.isWrite());
    }
}
