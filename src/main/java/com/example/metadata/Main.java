package com.example.metadata;

import com.example.metadata.http.HttpApi;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs the metadata service as an HTTP server.
 *
 * <pre>
 * java -jar metadata-service.jar [--port 8080] [--host 127.0.0.1] [--shards 4]
 * </pre>
 */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        int port = 8080;
        int shards = 4;
        String host = "127.0.0.1";
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(value(args, ++i, "--port"));
                case "--shards" -> shards = Integer.parseInt(value(args, ++i, "--shards"));
                case "--host" -> host = value(args, ++i, "--host");
                case "-h", "--help" -> {
                    System.out.println("usage: metadata-service [--port 8080] [--host 127.0.0.1] [--shards 4]");
                    return;
                }
                default -> {
                    System.err.println("unknown argument: " + args[i]);
                    System.exit(2);
                }
            }
        }
        if (shards < 1) throw new IllegalArgumentException("--shards must be >= 1");
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < shards; i++) ids.add("shard-" + i);

        HttpApi api = new HttpApi(new MetadataService(ids), new InetSocketAddress(host, port));
        api.start();
        Runtime.getRuntime().addShutdownHook(new Thread(api::stop));
        System.out.printf("metadata-service listening on http://%s:%d with %d shards%n", host, api.port(), shards);
    }

    private static String value(String[] args, int i, String flag) {
        if (i >= args.length) throw new IllegalArgumentException(flag + " needs a value");
        return args[i];
    }
}
