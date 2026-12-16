package io.github.aaf091.metadata;

import io.github.aaf091.metadata.http.HttpApi;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs the metadata service as an HTTP server.
 *
 * <pre>
 * java -jar metadata-service.jar [--port 8080] [--host 127.0.0.1] [--shards 4]
 *                                [--data-dir DIR] [--fsync always|never]
 * </pre>
 *
 * Without {@code --data-dir} everything is kept in memory and lost on exit.
 */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        int port = 8080;
        int shards = 4;
        String host = "127.0.0.1";
        Path dataDir = null;
        DiskStore.Fsync fsync = DiskStore.Fsync.ALWAYS;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(value(args, ++i, "--port"));
                case "--shards" -> shards = Integer.parseInt(value(args, ++i, "--shards"));
                case "--host" -> host = value(args, ++i, "--host");
                case "--data-dir" -> dataDir = Path.of(value(args, ++i, "--data-dir"));
                case "--fsync" -> fsync = switch (value(args, ++i, "--fsync")) {
                    case "always" -> DiskStore.Fsync.ALWAYS;
                    case "never" -> DiskStore.Fsync.NEVER;
                    default -> throw new IllegalArgumentException("--fsync must be always or never");
                };
                case "-v", "--version" -> {
                    System.out.println("metadata-service " + version());
                    return;
                }
                case "-h", "--help" -> {
                    System.out.println("usage: metadata-service [--port 8080] [--host 127.0.0.1] [--shards 4]"
                            + " [--data-dir DIR] [--fsync always|never] [--version]");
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

        MetadataService svc = dataDir == null ? new MetadataService(ids) : MetadataService.open(dataDir, ids, fsync);
        HttpApi api = new HttpApi(svc, new InetSocketAddress(host, port));
        api.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.stop();
            svc.close();
        }));
        System.out.printf("metadata-service " + version() + " listening on http://%s:%d with %d shards, %s%n", host, api.port(), shards,
                dataDir == null ? "in memory only" : "data in " + dataDir.toAbsolutePath() + " (fsync " + fsync.name().toLowerCase() + ")");
    }

    /** Version from the jar manifest, or "dev" when run from classes. */
    static String version() {
        String v = Main.class.getPackage().getImplementationVersion();
        return v == null ? "dev" : v;
    }

    private static String value(String[] args, int i, String flag) {
        if (i >= args.length) throw new IllegalArgumentException(flag + " needs a value");
        return args[i];
    }
}
