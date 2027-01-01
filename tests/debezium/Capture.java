import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import java.io.FileInputStream;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

// The consumer deliberately pauses before acknowledging a chosen batch
// so the test can kill it and exercise redelivery from the saved offset.
public class Capture {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        try (var input = new FileInputStream(args[0])) {
            p.load(input);
        }
        p.setProperty("database.password", System.getenv("CDC_PASSWORD"));
        AtomicBoolean failed = new AtomicBoolean(true);
        var delivered = new AtomicInteger();
        var engine = DebeziumEngine.create(Json.class)
            .using(p)
            .using((boolean success, String message, Throwable error) -> {
                if (error != null) error.printStackTrace();
                System.err.println(message);
                failed.set(!success);
            })
            .notifying((ChangeEvent<String, String> e) -> {
                if (e.value() == null) return;
                System.out.println(e.value());
                if (args.length > 1 && delivered.incrementAndGet() == 2) {
                    try {
                        Thread.sleep(120000);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }).build();
        Thread stop = new Thread(() -> {
            try {
                System.in.read();
                engine.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        stop.setDaemon(true);
        stop.start();
        engine.run();
        if (failed.get()) System.exit(1);
    }
}
