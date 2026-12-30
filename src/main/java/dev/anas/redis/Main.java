package dev.anas.redis;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.command.handlers.*;
import dev.anas.redis.persistence.AofLoader;
import dev.anas.redis.persistence.AofWriter;
import dev.anas.redis.pubsub.Broker;
import dev.anas.redis.pubsub.handlers.PublishCommand;
import dev.anas.redis.pubsub.handlers.SubscribeCommand;
import dev.anas.redis.pubsub.handlers.UnsubscribeCommand;
import dev.anas.redis.server.Server;
import dev.anas.redis.store.ExpirySweeper;
import dev.anas.redis.store.Store;
import dev.anas.redis.pubsub.Command;
import dev.anas.redis.ratelimit.RateLimiter;

public final class Main {
    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);

        Store store = new Store(config.maxMemory());

        AofWriter aof = config.appendOnly()
                ? new AofWriter(config.aofPath().toString())
                : null;

        Dispatcher dispatcher = new Dispatcher(aof);
        store.setEvictionListener(dispatcher::onEvicted);
        RateLimiter rateLimiter = new RateLimiter();

        dispatcher.register("config", new ConfigCommand(config));
        dispatcher.register("command", new CommandCommand(dispatcher));

        dispatcher.register("ping", new PingCommand());
        dispatcher.register("echo", new EchoCommand());
        dispatcher.register("quit", new QuitCommand());

        dispatcher.register("set", new SetCommand(store));
        dispatcher.register("get", new GetCommand(store));
        dispatcher.register("del", new DelCommand(store));

        dispatcher.register("exists", new ExistsCommand(store));
        dispatcher.register("expire", new ExpireCommand(store));
        dispatcher.register("pexpire", new PexpireCommand(store));
        dispatcher.register("pexpireat", new PexpireatCommand(store));
        dispatcher.register("ttl", new TtlCommand(store));
        dispatcher.register("pttl", new PttlCommand(store));
        dispatcher.register("persist", new PersistCommand(store));

        dispatcher.register("incr", new IncrCommand(store));
        dispatcher.register("decr", new DecrCommand(store));
        dispatcher.register("incrby", new IncrByCommand(store));

        dispatcher.register("append", new AppendCommand(store));
        dispatcher.register("strlen", new StrlenCommand(store));

        dispatcher.register("lpush", new LpushCommand(store));
        dispatcher.register("rpush", new RpushCommand(store));
        dispatcher.register("lpop", new LpopCommand(store));
        dispatcher.register("rpop", new RpopCommand(store));
        dispatcher.register("llen", new LlenCommand(store));
        dispatcher.register("lrange", new LrangeCommand(store));

        dispatcher.register("hset", new HsetCommand(store));
        dispatcher.register("hget", new HgetCommand(store));
        dispatcher.register("hdel", new HdelCommand(store));
        dispatcher.register("hgetall", new HgetallCommand(store));
        dispatcher.register("hexists", new HexistsCommand(store));

        dispatcher.register("ratelimit", new RatelimitCommand(rateLimiter));
        dispatcher.register("bgrewriteaof", new BgrewriteaofCommand(dispatcher, store));

        ExpirySweeper sweeper = new ExpirySweeper(store, 100);
        store.setSweeper(sweeper);
        sweeper.start();

        if (config.appendOnly()) {
            store.setEvictionPaused(true);
            try {
                AofLoader.replay(config.aofPath().toString(), dispatcher);
            } finally {
                store.setEvictionPaused(false);
            }
        }

        ScheduledExecutorService sched = null;
        if (config.appendOnly()) {
            sched = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "aof-rewrite");
                t.setDaemon(true);
                return t;
            });

            sched.scheduleWithFixedDelay(() -> {
                try {
                    dispatcher.maybeRewriteAof(store::snapshotAsCommands);
                } catch (Exception e) {
                    System.err.println("AOF rewrite failed: " + e);
                }
            }, 1, 1, TimeUnit.SECONDS);
        }
        ScheduledExecutorService rewriteSched = sched;

        Broker broker = new Broker();
        Map<String, Command> pubsub = Map.of(
                "subscribe", new SubscribeCommand(broker),
                "unsubscribe", new UnsubscribeCommand(broker),
                "publish", new PublishCommand(broker));

        Server server = new Server(config.port(), dispatcher, pubsub, broker);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop();
            sweeper.stop();

            if (rewriteSched != null) {
                rewriteSched.shutdown();
                try {
                    rewriteSched.awaitTermination(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (aof != null) {
                try {
                    aof.close();
                } catch (IOException e) {
                    System.err.println("AOF close failed: " + e.getMessage());
                }
            }
        }));

        server.start();

    }
}