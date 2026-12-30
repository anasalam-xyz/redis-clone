package dev.anas.redis.command.handlers;

import dev.anas.redis.command.Command;
import dev.anas.redis.protocol.Reply;
import dev.anas.redis.store.Store;
import dev.anas.redis.store.StoreResult;

public final class DecrCommand implements Command {
    private final Store store;

    public DecrCommand(Store store) {
        this.store = store;
    }

    @Override
    public Reply execute(byte[][] args) {
        if (args.length != 1) {
            return new Reply.Error("ERR wrong number of arguments for 'decr' command");
        }

        try {
            return switch (store.incrementBy(args[0], -1L)) {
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
