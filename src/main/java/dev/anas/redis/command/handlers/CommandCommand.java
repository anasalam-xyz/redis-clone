package dev.anas.redis.command.handlers;

import dev.anas.redis.command.Command;
import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.protocol.Reply;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public final class CommandCommand implements Command {
    private final Dispatcher dispatcher;

    public CommandCommand(Dispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    @Override
    public Reply execute(byte[][] args) {
        if (args.length == 0) {
            return new Reply.Array(List.of());
        }

        String sub = new String(args[0], StandardCharsets.US_ASCII).toLowerCase(Locale.ROOT);
        return switch (sub) {
            case "docs" -> new Reply.Array(List.of());
            case "count" -> {
                if (args.length != 1) {
                    yield new Reply.Error("ERR wrong number of arguments for 'command|count' command");
                }
                yield new Reply.Integer(dispatcher.commandCount());
            }
            case "list" -> {
                if (args.length != 1) {
                    yield new Reply.Error("ERR wrong number of arguments for 'command|list' command");
                }
                List<Reply> names = new ArrayList<>();
                for (String name : dispatcher.commandNames()) {
                    names.add(new Reply.BulkString(name.getBytes(StandardCharsets.US_ASCII)));
                }
                yield new Reply.Array(names);
            }
            case "info" -> {
                List<Reply> items = new ArrayList<>();
                for (int i = 1; i < args.length; i++) {
                    items.add(new Reply.Null());
                }
                yield new Reply.Array(items);
            }
            default -> new Reply.Error("ERR unknown subcommand '" + sub + "'. Try COMMAND HELP.");
        };
    }

    @Override
    public boolean isWrite() {
        return false;
    }
}
