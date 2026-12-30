package dev.anas.redis.command.handlers;

import dev.anas.redis.command.Command;
import dev.anas.redis.protocol.Reply;

public final class QuitCommand implements Command {

    @Override
    public Reply execute(byte[][] args) {
        if (args.length != 0) {
            return new Reply.Error("ERR wrong number of arguments for 'quit' command");
        }
        return new Reply.SimpleString("OK");
    }

    @Override
    public boolean isWrite() {
        return false;
    }
}
