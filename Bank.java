import java.util.concurrent.*;
import java.util.*;

public class Bank{
    static ConcurrentHashMap<String, Integer> wallet = new ConcurrentHashMap<>();
    static BlockingQueue<String> notificationQueue = new ArrayBlockingQueue<>(100);
    public static void createAccount(String userId, int balance) {
        wallet.putIfAbsent(userId, balance);
    }
    public static int getBalance(String userId) {
        return wallet.getOrDefault(userId, 0);
    }
    public static void deposit(String userId, int amount) {
        wallet.compute(userId, (k, v) -> {
            if (v == null) v = 0;
            return v + amount;
        });
    }

    public static void withdraw(String userId, int amount) {
        wallet.compute(userId, (k, v) -> {
            if (v == null || v < amount) {
                System.out.println("Withdraw Failed for " + userId);
                return v;
            }
            System.out.println("Withdraw Success for " + userId);
            return v - amount;
        });
    }
    public static void transfer(String fromUser, String toUser, int amount) {

        String firstLock = fromUser.compareTo(toUser) < 0 ? fromUser : toUser;
        String secondLock = fromUser.compareTo(toUser) < 0 ? toUser : fromUser;

        synchronized (firstLock) {
            synchronized (secondLock) {

                int fromBalance = getBalance(fromUser);

                if (fromBalance < amount) {
                    System.out.println("Transfer Failed: " + fromUser + " (Insufficient Funds)");
                    return;
                }

                wallet.put(fromUser, fromBalance - amount);
                wallet.put(toUser, getBalance(toUser) + amount);

                System.out.println("Transfer: " + fromUser + " -> " + toUser + " ($" + amount + ")");
                try {
                    String event = "RECEIPT: $" + amount + " moved " + fromUser + " -> " + toUser;
                    notificationQueue.put(event);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
    public static void startNotificationService() {
        Runnable emailConsumer = () -> {
            try {
                while (true) {
                    String message = notificationQueue.take();
                    Thread.sleep(200); 
                    System.out.println("[EMAIL ALERT SENT] " + message);
                }
            } catch (InterruptedException e) {
                System.out.println("Notification service shutting down.");
            }
        };
        Thread consumerThread = new Thread(emailConsumer);
        consumerThread.setDaemon(true); 
        consumerThread.start();
    }
    static class TokenBucket {
        int capacity;
        int tokens;
        int refillRate; 
        long lastRefillTime;

        public TokenBucket(int capacity, int refillRate) {
            this.capacity = capacity;
            this.tokens = capacity;
            this.refillRate = refillRate;
            this.lastRefillTime = System.currentTimeMillis();
        }

        public synchronized boolean allowRequest() {
            refill();

            if (tokens > 0) {
                tokens--;
                return true;
            }
            return false;
        }

        private void refill() {
            long now = System.currentTimeMillis();
            long timePassed = (now - lastRefillTime) / 1000;

            if (timePassed > 0) {
                int tokensToAdd = (int) (timePassed * refillRate);
                tokens = Math.min(capacity, tokens + tokensToAdd);
                lastRefillTime = now;
            }
        }
    }

    static ConcurrentHashMap<String, TokenBucket> rateLimiter = new ConcurrentHashMap<>();

    public static boolean allowRequest(String userId) {
        rateLimiter.putIfAbsent(userId, new TokenBucket(10, 2)); 
        return rateLimiter.get(userId).allowRequest();
    }
    public static void main(String[] args) throws InterruptedException {
        startNotificationService();
        createAccount("A", 1000);
        createAccount("B", 500);
        createAccount("C", 200);

        ExecutorService executor = Executors.newFixedThreadPool(10);

        for (int i = 0; i < 20; i++) {
            executor.submit(() -> {
                if (allowRequest("A"))
                    transfer("A", "B", 100);
                else
                    System.out.println("Rate limit exceeded for A");
            });

            executor.submit(() -> {
                if (allowRequest("B"))
                    transfer("B", "C", 50);
                else
                    System.out.println("Rate limit exceeded for B");
            });

            executor.submit(() -> {
                if (allowRequest("C"))
                    transfer("C", "A", 30);
                else
                    System.out.println("Rate limit exceeded for C");
            });
        }

        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.MINUTES);
        Thread.sleep(7000);
        System.out.println("\nFinal Balances:");
        System.out.println("A: " + getBalance("A"));
        System.out.println("B: " + getBalance("B"));
        System.out.println("C: " + getBalance("C"));
    }
}