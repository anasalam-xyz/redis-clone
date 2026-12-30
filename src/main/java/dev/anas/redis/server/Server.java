package dev.anas.redis.server;

import dev.anas.redis.command.Dispatcher;
import dev.anas.redis.pubsub.Broker;
import dev.anas.redis.pubsub.Command;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class Server {
    private final int port;
    private final Dispatcher dispatcher;
    private final Map<String, Command> pubsub;
    private final Broker broker;
    private volatile boolean running = true;
    private volatile ServerSocket serverSocket;
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();


    public Server(int port, Dispatcher dispatcher, Map<String, Command> pubsub) {
        this(port, dispatcher, pubsub, null);
    }

    public Server(int port, Dispatcher dispatcher, Map<String, Command> pubsub, Broker broker) {
        this.port = port;
        this.dispatcher = dispatcher;
        this.pubsub = pubsub;
        this.broker = broker;
    }

    public void start() throws IOException {
        try (ServerSocket server = new ServerSocket(port, 1024)) {
            System.out.println("listening on " + port);
            this.serverSocket = server;

            while (running) {
                Socket client;
                try {
                    client = server.accept();
                } catch (SocketException e) {
                    if (!running) break;
                    throw e;
                }
                if (!running) {
                    client.close();
                    break;
                }

                clients.add(client);
                executor.execute(() -> {
                    try {
                        new ClientHandler(client, dispatcher, pubsub, broker).run();
                    } finally {
                        clients.remove(client);
                    }
                });
            }
        }
    }

    public void stop() {
        running = false;
        ServerSocket ss = this.serverSocket;
        if (ss != null) {
            try {
                ss.close();
            } catch (IOException ignored) {
            }
        }

        for (Socket s : clients) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }

        executor.shutdown();
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}