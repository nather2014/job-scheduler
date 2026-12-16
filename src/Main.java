import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.logging.Logger;

public class Main {

    static class JobScheduler {

        private final ExecutorService executorService = Executors.newFixedThreadPool(2);
        private final Map<String, Future<?>> jobFutures = new ConcurrentHashMap<>();
        private static final Logger logger = Logger.getLogger(JobScheduler.class.getName());

        public Future<?> submit(String jobId, Runnable job) {
            Future<?> future = executorService.submit(() -> {

                logger.info(jobId + " is starting on thread: " + Thread.currentThread().getName());
                try {
                    job.run();
                } finally {
                    logger.info(jobId + " has finished on thread: " + Thread.currentThread().getName());
                }
            });
            jobFutures.put(jobId, future);
            return future;              
        }

        public void shutdown() {
            executorService.shutdown();
        }

        public boolean cancel(String jobId) {
            Future<?> future = jobFutures.get(jobId);
            if (future != null) {
                return future.cancel(true);
            }
            return false;
        }

        public static void main(String[] args) {

            JobScheduler jobScheduler = new JobScheduler();

            for (int i = 0; i < 3; i++) {
                int jobId = i;
                Future<?> future = jobScheduler.submit("Job" + jobId, () -> logger.info(Thread.currentThread().getName()));
                logger.info(future.isDone() + "");
            }

            jobScheduler.cancel("Job1");

        }

    }
}
