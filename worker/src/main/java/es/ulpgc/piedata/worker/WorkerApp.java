package es.ulpgc.piedata.worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of {@code worker.jar}. All behaviour comes from configuration
 * ({@code worker.properties}, {@code CONFIG_FILE}, environment variables, {@code -D}), e.g.
 * <pre>
 *   WORKER_ROLES=crawl,search SERVER_PORT=7110 HZ_MEMBERS=192.168.1.10,192.168.1.11 \
 *     java -jar worker/target/worker.jar
 * </pre>
 */
public final class WorkerApp {

    private WorkerApp() {
    }

    public static void main(String[] args) {
        WorkerConfig config = WorkerConfig.load();
        WorkerLogging.identify(config);
        Logger log = LoggerFactory.getLogger(WorkerApp.class);
        Worker worker = new Worker(config);
        Runtime.getRuntime().addShutdownHook(new Thread(worker::close, "worker-shutdown"));
        try {
            worker.start();
        } catch (Exception e) {
            log.error("worker failed to start", e);
            worker.close();
            System.exit(1);
        }
    }
}
