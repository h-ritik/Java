import java.sql.Time;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.locks.ReadWriteLock;

public class TaskScheduler {

    private volatile boolean shutdown = false;
    private final BlockingQueue<Runnable> queue;
    private final List<Thread> workers;
    private static final Runnable POISON_PILL = () -> {};
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    private void workerLoop(){

        String name = Thread.currentThread().getName();
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Runnable task = queue.take();
                if (task == POISON_PILL) break;
                task.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                System.out.println("task failed: " + e.getMessage());
            }
        }

        System.out.println(name + " stopped!!");

    }

    public void start() {
        for (Thread w: workers) {
            w.start();
        }
    }

    public void submit(Runnable task) throws InterruptedException {
        lock.readLock().lock();
        try {
            if (shutdown) {
                throw new IllegalStateException("Scheduler is shut down");
            }
            queue.put(task);
        } finally {
            lock.readLock().unlock();
        }


    }

    public List<Runnable> shutdownNow() {
        shutdown = true;
        for (Thread w: workers) {
            w.interrupt();
        }
        List<Runnable> notRun = new ArrayList<>();
        queue.drainTo(notRun);
        return notRun;
    }

    public void awaitTermination() throws InterruptedException {
        for (Thread w: workers) {
            w.join();
        }
    }

    public void shutdown() throws InterruptedException {
        lock.writeLock().lock();
        try {
            shutdown = true;
            for (int i = 0; i < workers.size(); i++) {
                queue.put(POISON_PILL);
            }
        } finally {
            lock.writeLock().unlock();
        }


    }

    public TaskScheduler(int workerCount, int capacity) {
        queue = new LinkedBlockingQueue<>(capacity);
        workers = new ArrayList<>();
        for (int i=0;i<workerCount;i++) {
            workers.add(new Thread(this::workerLoop,"Worker-"+i));
        }
    }



    public static void main(String[] args) throws InterruptedException {
        TaskScheduler scheduler = new TaskScheduler(2,100);
        scheduler.start();
        for (int i=1;i<=8;i++) {
            int id = i;
            scheduler.submit(()-> {
                String name = Thread.currentThread().getName();
                if (id == 2) {
                    throw new RuntimeException("task 2 failed");
                } else if (id==3) {
                    System.out.println( "Worker " + name + " started task: " + id);
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    System.out.println("Worker " + name + " finished task: " + id);
                }
                else {
                    System.out.println( "Worker " + name + " started task: " + id);
                    System.out.println("Worker " + name + " finished task: " + id);
                }

            });
        }
//        Thread.sleep(500);
//        List<Runnable> notRun = scheduler.shutdownNow();
//        System.out.println("unfinished task: " + notRun.size());
//
//        scheduler.awaitTermination();
//        System.out.println("All workers finished");

        scheduler.shutdown();
        scheduler.awaitTermination();
        System.out.println("All workers finished");
    }

}
