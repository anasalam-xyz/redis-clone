package dev.anas.redis.command.handlers;

import dev.anas.redis.command.Command;
import dev.anas.redis.protocol.Reply;
import dev.anas.redis.store.Store;
import dev.anas.redis.store.StoreResult;

import java.nio.charset.StandardCharsets;

public final class IncrByCommand implements Command {
    private final Store store;

    public IncrByCommand(Store store) {
        this.store = store;
    }

    @Override
    public Reply execute(byte[][] args) {
        if (args.length != 2) {
            return new Reply.Error("ERR wrong number of arguments for 'incrby' command");
        }

        long increment;
        try {
            increment = Long.parseLong(new String(args[1], StandardCharsets.US_ASCII));
        } catch (NumberFormatException e) {
            return new Reply.Error("ERR value is not an integer or out of range");
        }

        try {
            return switch (store.incrementBy(args[0], increment)) {
                case StoreResult.Success<Long> s -> new Reply.Integer(s.value());
                case StoreResult.WrongType<Long> w -> WRONGTYPE;
            };
        } catch (NumberFormatException | ArithmeticException e) {
            return new Reply.Error("ERR value is not an integer or out of range");
        }
    }

    @Override
    public boolean isWrite() {
        return true;
    }
}
