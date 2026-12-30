package dev.anas.redis.testsupport;

import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.command.handlers.DelCommand;
import dev.anas.redis.command.handlers.ExpireCommand;
import dev.anas.redis.command.handlers.GetCommand;
import dev.anas.redis.command.handlers.HsetCommand;
import dev.anas.redis.command.handlers.PexpireCommand;
import dev.anas.redis.command.handlers.PexpireatCommand;
import dev.anas.redis.command.handlers.RpushCommand;
import dev.anas.redis.command.handlers.SetCommand;
import dev.anas.redis.persistence.AofWriter;
import dev.anas.redis.protocol.ParseResult;
import dev.anas.redis.protocol.RespParser;
import dev.anas.redis.store.Store;
import dev.anas.redis.store.Value;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Small helpers shared by the persistence tests. */
public final class Support {
    private Support() {
    }

    public static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static String s(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** cmd("SET", "k", "v") -> the byte[][] form the dispatcher and AOF use. */
    public static byte[][] cmd(String... parts) {
        byte[][] out = new byte[parts.length][];
        for (int i = 0; i < parts.length; i++) {
            out[i] = b(parts[i]);
        }
        return out;
    }

    public static List<String> strs(byte[][] command) {
        List<String> out = new ArrayList<>(command.length);
        for (byte[] part : command) {
            out.add(s(part));
        }
        return out;
    }

    public static List<List<String>> drain(Iterator<byte[][]> it) {
        List<List<String>> out = new ArrayList<>();
        while (it.hasNext()) {
            out.add(strs(it.next()));
        }
        return out;
    }

    /** Parses an AOF file back into commands, the same way AofLoader does. */
    public static List<List<String>> readAof(Path file) throws IOException {
        List<List<String>> out = new ArrayList<>();
        RespParser parser = new RespParser();
        byte[] data = Files.readAllBytes(file);
        parser.append(data, 0, data.length);
        ParseResult r;
        while ((r = parser.next()) instanceof ParseResult.Parsed p) {
            out.add(strs(p.args()));
        }
        if (r instanceof ParseResult.ParseError e) {
            throw new IOException("Corrupt AOF: " + e.message());
        }
        return out;
    }

    /** A dispatcher with the commands the persistence tests need. aof may be null. */
    public static Dispatcher dispatcher(Store store, AofWriter aof) {
        Dispatcher d = new Dispatcher(aof);
        d.register("set", new SetCommand(store));
        d.register("get", new GetCommand(store));
        d.register("del", new DelCommand(store));
        d.register("expire", new ExpireCommand(store));
        d.register("pexpire", new PexpireCommand(store));
        d.register("pexpireat", new PexpireatCommand(store));
        d.register("rpush", new RpushCommand(store));
        d.register("hset", new HsetCommand(store));
        return d;
    }

    /** The string stored at key, or null if the key is absent or not a string. */
    public static String str(Store store, String key) {
        Value v = store.get(b(key));
        return v instanceof Value.StringValue sv ? s(sv.bytes()) : null;
    }

    /** The list stored at key (head to tail), or null if absent or not a list. */
    public static List<String> list(Store store, String key) {
        Value v = store.get(b(key));
        if (!(v instanceof Value.ListValue lv)) {
            return null;
        }
        List<String> out = new ArrayList<>();
        for (byte[] element : lv.items()) {
            out.add(s(element));
        }
        return out;
    }

    /** The hash stored at key as a sorted map, or null if absent or not a hash. */
    public static Map<String, String> hash(Store store, String key) {
        Value v = store.get(b(key));
        if (!(v instanceof Value.HashValue hv)) {
            return null;
        }
        Map<String, String> out = new TreeMap<>();
        for (var e : hv.fields().entrySet()) {
            out.put(s(e.getKey().bytes()), s(e.getValue()));
        }
        return out;
    }

    /** e0, e1, ... e(n-1) */
    public static byte[][] elems(int n) {
        byte[][] out = new byte[n][];
        for (int i = 0; i < n; i++) {
            out[i] = b("e" + i);
        }
        return out;
    }

    /** f0, v0, f1, v1, ... (n field/value pairs) */
    public static byte[][] pairs(int n) {
        byte[][] out = new byte[n * 2][];
        for (int i = 0; i < n; i++) {
            out[2 * i] = b("f" + i);
            out[2 * i + 1] = b("v" + i);
        }
        return out;
    }
}