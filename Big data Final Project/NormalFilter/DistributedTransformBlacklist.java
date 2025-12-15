package cn.spark.study.streaming;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.*;
import scala.Tuple2;
import java.io.Serializable;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;

public class DistributedTransformBlacklist implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String INITIAL_BLACKLIST_CSV_PATH = "hdfs:///data/blacklist.csv";
    
    // Use volatile to ensure visibility across threads
    private volatile transient org.apache.spark.broadcast.Broadcast<Set<String>> initialBlacklistBroadcast;
    private volatile transient org.apache.spark.broadcast.Broadcast<Set<String>> dynamicBlacklistBroadcast;
    private static final SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd_HH:mm:ss");
    
    // Cumulative metrics (never reset - for lifetime statistics)
    private transient AtomicLong cumulativeTotalEvents;
    private transient AtomicLong cumulativeBlacklistedEvents;
    private transient AtomicLong cumulativeValidEvents;
    
    // Period metrics (reset every 30s - for current period statistics)
    private transient AtomicLong periodTotalEvents;
    private transient AtomicLong periodBlacklistedEvents;
    private transient AtomicLong periodValidEvents;
    private transient AtomicLong periodBlacklistChecks;
    private transient AtomicLong periodProcessingTimeMs;
    private transient AtomicLong periodMaxBatchProcessingTimeMs;
    private transient AtomicLong periodWindowProcessingTimeMs;
    
    // Track user clicks in current period for retroactive classification
    private transient Map<String, Integer> userClicksInCurrentPeriod;
    
    // Timing tracking
    private transient long lastMetricsReportTime;
    private transient long applicationStartTime;
    
    // Blacklist update metrics
    private transient AtomicLong totalBlacklistUpdates;
    private transient AtomicLong totalUsersAddedToBlacklist;
    private transient AtomicLong totalRetroactiveReclassifications;
    
    private JavaPairRDD<String, Boolean> loadInitialBlacklist(JavaStreamingContext jssc) {
        long startTime = System.currentTimeMillis();
        try {
            JavaRDD<String> csvData = jssc.sparkContext().textFile(INITIAL_BLACKLIST_CSV_PATH);
            JavaPairRDD<String, Boolean> blacklistRDD = csvData
                .filter(line -> !line.startsWith("username"))
                .mapToPair(line -> {
                    String[] parts = line.split(",");
                    if (parts.length >= 2) {
                        String username = parts[0].trim();
                        boolean isBlacklisted = Boolean.parseBoolean(parts[1].trim());
                        return new Tuple2<>(username, isBlacklisted);
                    }
                    return new Tuple2<>("", false);
                })
                .filter(tuple -> !tuple._1.isEmpty() && tuple._2);
            
            blacklistRDD.cache();
            
            // Collect the initial blacklist and create a broadcast variable
            List<Tuple2<String, Boolean>> blacklistList = blacklistRDD.collect();
            Set<String> blacklistSet = new HashSet<>();
            for (Tuple2<String, Boolean> tuple : blacklistList) {
                if (tuple._2) {
                    blacklistSet.add(tuple._1);
                }
            }
            
            long loadTime = System.currentTimeMillis() - startTime;
            System.out.println("✅ Loaded initial blacklist users: " + blacklistSet.size() + ", time taken: " + loadTime + "ms");
            initialBlacklistBroadcast = jssc.sparkContext().broadcast(blacklistSet);
            
            return blacklistRDD;
        } catch (Exception e) {
            System.err.println("❌ Failed to load blacklist: " + e.getMessage());
            e.printStackTrace();
            initialBlacklistBroadcast = jssc.sparkContext().broadcast(new HashSet<String>());
            return jssc.sparkContext().emptyRDD().mapToPair(tuple -> new Tuple2<>("", false));
        }
    }
    
    private String formatLogWithTimestamp(String username) {
        return dateFormat.format(new Date()) + " " + username.trim();
    }
    
    /**
     * Update dynamic blacklist broadcast variable (synchronized for thread safety)
     */
    private synchronized void updateDynamicBlacklistBroadcast(JavaStreamingContext jssc, 
                                                               List<String> newBlacklistedUsers,
                                                               Map<String, Integer> retroactiveClickCounts) {
        long startTime = System.currentTimeMillis();
        
        // Get current dynamic blacklist
        Set<String> currentBlacklist = dynamicBlacklistBroadcast != null ? 
            new HashSet<>(dynamicBlacklistBroadcast.value()) : new HashSet<>();
        
        // Add new users
        int beforeSize = currentBlacklist.size();
        currentBlacklist.addAll(newBlacklistedUsers);
        int afterSize = currentBlacklist.size();
        int actualNewUsers = afterSize - beforeSize;
        
        // Update broadcast variable
        if (dynamicBlacklistBroadcast != null) {
            dynamicBlacklistBroadcast.unpersist();
        }
        dynamicBlacklistBroadcast = jssc.sparkContext().broadcast(currentBlacklist);
        
        long updateTime = System.currentTimeMillis() - startTime;
        
        // Update metrics
        totalBlacklistUpdates.incrementAndGet();
        totalUsersAddedToBlacklist.addAndGet(actualNewUsers);
        
        // Handle retroactive reclassification
        int totalRetroactiveClicks = 0;
        for (String username : newBlacklistedUsers) {
            Integer previousValidClicks = retroactiveClickCounts.get(username);
            if (previousValidClicks != null && previousValidClicks > 0) {
                totalRetroactiveClicks += previousValidClicks;
            }
        }
        
        if (totalRetroactiveClicks > 0) {
            // Reclassify these clicks from valid to blacklisted
            periodValidEvents.addAndGet(-totalRetroactiveClicks);
            periodBlacklistedEvents.addAndGet(totalRetroactiveClicks);
            
            cumulativeValidEvents.addAndGet(-totalRetroactiveClicks);
            cumulativeBlacklistedEvents.addAndGet(totalRetroactiveClicks);
            
            totalRetroactiveReclassifications.addAndGet(totalRetroactiveClicks);
            
            System.out.println("   🔄 Retroactively reclassified " + totalRetroactiveClicks + 
                             " previous clicks as blacklisted behavior");
        }
        
        System.out.println("🔄 Updated dynamic blacklist broadcast variable");
        System.out.println("   📊 Previous size: " + beforeSize + " → New size: " + afterSize + " (+" + actualNewUsers + " users)");
        System.out.println("   ⏱️  Broadcast variable update time: " + updateTime + "ms");
        
        if (updateTime > 500) {
            System.out.println("   ⚠️  High broadcast variable update latency: " + updateTime + "ms (target: < 500ms)");
        }
    }
    
    /**
     * Report performance metrics periodically
     */
    private void reportPerformanceMetrics() {
        long currentTime = System.currentTimeMillis();
        long timeSinceLastReport = currentTime - lastMetricsReportTime;
        
        // Report every 30 seconds
        if (timeSinceLastReport >= 30000) {
            // Period statistics (last 30s)
            long periodEvents = periodTotalEvents.get();
            long periodBlacklisted = periodBlacklistedEvents.get();
            long periodValid = periodValidEvents.get();
            long periodChecks = periodBlacklistChecks.get();
            
            // Cumulative statistics (lifetime)
            long totalEvents = cumulativeTotalEvents.get();
            long totalBlacklisted = cumulativeBlacklistedEvents.get();
            long totalValid = cumulativeValidEvents.get();
            
            // Calculate rates
            double periodBlockingRate = periodEvents > 0 ? 
                (periodBlacklisted * 100.0 / periodEvents) : 0;
            double cumulativeBlockingRate = totalEvents > 0 ? 
                (totalBlacklisted * 100.0 / totalEvents) : 0;
            
            long avgProcessingTime = periodEvents > 0 ? 
                periodProcessingTimeMs.get() / periodEvents : 0;
            long maxBatchTime = periodMaxBatchProcessingTimeMs.get();
            long avgWindowTime = totalBlacklistUpdates.get() > 0 ? 
                periodWindowProcessingTimeMs.get() / totalBlacklistUpdates.get() : 0;
            
            // Get blacklist sizes
            int initialBlacklistSize = 0;
            int dynamicBlacklistSize = 0;
            try {
                if (initialBlacklistBroadcast != null) {
                    initialBlacklistSize = initialBlacklistBroadcast.value().size();
                }
                if (dynamicBlacklistBroadcast != null) {
                    dynamicBlacklistSize = dynamicBlacklistBroadcast.value().size();
                }
            } catch (Exception e) {
                System.err.println("Failed to get blacklist statistics: " + e.getMessage());
            }
            
            // Calculate throughput (for last 30s period)
            double eventsPerSecond = periodEvents * 1000.0 / timeSinceLastReport;
            double blacklistCheckRate = periodChecks * 1000.0 / timeSinceLastReport;
            
            // Application uptime
            long uptimeSeconds = (currentTime - applicationStartTime) / 1000;
            long uptimeMinutes = uptimeSeconds / 60;
            long uptimeHours = uptimeMinutes / 60;
            
            System.out.println("\n╔═══════════════════════════════════════════════════════════════════");
            System.out.println("║          📊 Performance Metrics Report                     ║");
            System.out.println("╠═══════════════════════════════════════════════════════════════════");
            System.out.println("║ 📈 PERIOD Statistics (Last 30s):                                  ");
            System.out.println("║    • Events Processed: " + String.format("%-42d", periodEvents) + "       ");
            System.out.println("║    • Blacklisted Events: " + String.format("%-42d", periodBlacklisted) + "       ");
            System.out.println("║    • Valid Events: " + String.format("%-42d", periodValid) + "       ");
            System.out.println("║    • Period Blocking Rate: " + String.format("%-37.2f%%", periodBlockingRate) + "       ");
            System.out.println("║    • Throughput: " + String.format("%-44.2f", eventsPerSecond) + " events/s        ");
            System.out.println("║                                                                   ");
            System.out.println("║ 📊 CUMULATIVE Statistics (Lifetime):                              ");
            System.out.println("║    • Total Events: " + String.format("%-42d", totalEvents) + "       ");
            System.out.println("║    • Total Blacklisted: " + String.format("%-42d", totalBlacklisted) + "       ");
            System.out.println("║    • Total Valid: " + String.format("%-42d", totalValid) + "       ");
            System.out.println("║    • Lifetime Blocking Rate: " + String.format("%-37.2f%%", cumulativeBlockingRate) + "       ");
            System.out.println("║    • Total Retroactive Reclassifications: " + String.format("%-24d", totalRetroactiveReclassifications.get()) + "       ");
            System.out.println("║                                                                   ");
            System.out.println("║ ⚡ Performance Metrics:                                            ");
            System.out.println("║    • Avg Batch Processing Time: " + String.format("%-34d", avgProcessingTime) + " ms        ");
            System.out.println("║    • Max Batch Processing Time: " + String.format("%-34d", maxBatchTime) + " ms        ");
            System.out.println("║    • Avg Window Processing Time: " + String.format("%-34d", avgWindowTime) + " ms        ");
            System.out.println("║    • Blacklist Check Rate: " + String.format("%-36.2f", blacklistCheckRate) + " checks/s        ");
            System.out.println("║                                                            ");
            System.out.println("║ 🛡️  Blacklist Status:                                       ");
            System.out.println("║    • Initial Blacklist Users: " + String.format("%-36d", initialBlacklistSize) + "       ");
            System.out.println("║    • Dynamic Blacklist Users: " + String.format("%-36d", dynamicBlacklistSize) + "       ");
            System.out.println("║    • Total Blacklist Size: " + String.format("%-39d", initialBlacklistSize + dynamicBlacklistSize) + "       ");
            System.out.println("║    • Blacklist Update Count: " + String.format("%-38d", totalBlacklistUpdates.get()) + "       ");
            System.out.println("║    • Total Users Added to Dynamic BL: " + String.format("%-28d", totalUsersAddedToBlacklist.get()) + "       ");
            System.out.println("║                                                            ");
            System.out.println("║ ⏱️  System Uptime: " + String.format("%dh %dm %ds", uptimeHours % 24, uptimeMinutes % 60, uptimeSeconds % 60) + "                               ");
            System.out.println("╚═══════════════════════════════════════════════════════════════════");
            
            // Performance warnings
            if (avgProcessingTime > 200) {
                System.out.println("⚠️  Warning: High average batch processing time (" + avgProcessingTime + "ms > 200ms)");
            }
            if (maxBatchTime > 3000) {
                System.out.println("⚠️  Warning: Maximum batch processing time exceeds target (" + maxBatchTime + "ms > 3000ms)");
            }
            if (periodEvents == 0 && totalEvents > 0) {
                System.out.println("ℹ️  Info: No events in last 30s period (showing cumulative stats)");
            }
            
            System.out.println();
            
            // Reset ONLY period metrics, keep cumulative ones
            periodTotalEvents.set(0);
            periodBlacklistedEvents.set(0);
            periodValidEvents.set(0);
            periodBlacklistChecks.set(0);
            periodProcessingTimeMs.set(0);
            periodMaxBatchProcessingTimeMs.set(0);
            periodWindowProcessingTimeMs.set(0);
            
            // ✨ NEW: Clear user click tracking for new period
            userClicksInCurrentPeriod.clear();
            
            lastMetricsReportTime = currentTime;
        }
    }
    
    public void startStreaming() {
        SparkConf conf = new SparkConf()
            .setAppName("TransformBlacklist")
            .setMaster("local[2]")
            .set("spark.streaming.backpressure.enabled", "true")
            .set("spark.streaming.receiver.maxRate", "1000");
        
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Durations.seconds(5));
        jssc.sparkContext().setLogLevel("WARN");
        
        // Initialize cumulative metrics (never reset)
        cumulativeTotalEvents = new AtomicLong(0);
        cumulativeBlacklistedEvents = new AtomicLong(0);
        cumulativeValidEvents = new AtomicLong(0);
        
        // Initialize period metrics (reset every 30s)
        periodTotalEvents = new AtomicLong(0);
        periodBlacklistedEvents = new AtomicLong(0);
        periodValidEvents = new AtomicLong(0);
        periodBlacklistChecks = new AtomicLong(0);
        periodProcessingTimeMs = new AtomicLong(0);
        periodMaxBatchProcessingTimeMs = new AtomicLong(0);
        periodWindowProcessingTimeMs = new AtomicLong(0);
        
        // Initialize other metrics
        totalBlacklistUpdates = new AtomicLong(0);
        totalUsersAddedToBlacklist = new AtomicLong(0);
        totalRetroactiveReclassifications = new AtomicLong(0);
        lastMetricsReportTime = System.currentTimeMillis();
        applicationStartTime = System.currentTimeMillis();
        
        // Initialize user click tracking
        userClicksInCurrentPeriod = new ConcurrentHashMap<>();
        
        // Load initial blacklist and create broadcast variable
        loadInitialBlacklist(jssc);
        
        // Initialize empty dynamic blacklist
        dynamicBlacklistBroadcast = jssc.sparkContext().broadcast(new HashSet<String>());
        
        JavaReceiverInputDStream<String> userInputDStream = jssc.socketTextStream("localhost", 9999);
        
        // Add timestamp to input usernames
        JavaDStream<String> formattedLogDStream = userInputDStream.map(username -> {
            if (username == null || username.trim().isEmpty()) return "invalid_input";
            return formatLogWithTimestamp(username);
        });
        
        // Separate processing for blacklisted and non-blacklisted users
        JavaPairDStream<String, String> userLogDStream = formattedLogDStream
            .filter(log -> !"invalid_input".equals(log))
            .mapToPair(log -> {
                String[] parts = log.split(" ");
                return parts.length >= 2 ? new Tuple2<>(parts[1], log) : new Tuple2<>("invalid", log);
            })
            .filter(tuple -> !tuple._1.equals("invalid"));
        
        JavaPairDStream<String, Integer> nonBlacklistedUserClickCountDStream = userLogDStream
            .transformToPair(rdd -> {
                // Capture broadcast variables in driver
                final org.apache.spark.broadcast.Broadcast<Set<String>> currentInitialBL = initialBlacklistBroadcast;
                final org.apache.spark.broadcast.Broadcast<Set<String>> currentDynamicBL = dynamicBlacklistBroadcast;
                
                return rdd.filter(tuple -> {
                    // Check broadcast variables on executor
                    boolean inInitial = currentInitialBL != null && currentInitialBL.value().contains(tuple._1);
                    boolean inDynamic = currentDynamicBL != null && currentDynamicBL.value().contains(tuple._1);
                    return !inInitial && !inDynamic;
                }).mapToPair(tuple -> new Tuple2<>(tuple._1, 1));
            });
        
        // Count clicks per user with 1-minute window, 5-second slide (only non-blacklisted users)
        JavaPairDStream<String, Integer> userClickCountsWindowed = nonBlacklistedUserClickCountDStream
            .reduceByKeyAndWindow((v1, v2) -> v1 + v2, Durations.minutes(1), Durations.seconds(5));
        
        // Detect high-frequency access users and update dynamic blacklist
        userClickCountsWindowed.foreachRDD((rdd, time) -> {
            long windowStartTime = System.currentTimeMillis();
            
            if (!rdd.isEmpty()) {
                System.out.println("\n=== Time Window Statistics (Non-blacklisted users only): " + time + " ===");
                
                // Find users with more than 10 clicks
                JavaPairRDD<String, Integer> highFreqUsers = rdd.filter(tuple -> tuple._2 > 10);
                
                long newBlacklistCount = highFreqUsers.count();
                if (newBlacklistCount > 0) {
                    System.out.println("🚨 Found " + newBlacklistCount + " high-frequency access users, automatically adding to blacklist:");
                    
                    // Collect new blacklisted users
                    List<Tuple2<String, Integer>> blacklisted = highFreqUsers.collect();
                    List<String> newBlacklistedUsernames = new ArrayList<>();
                    
                    // ✨ NEW: Collect retroactive click counts from current period
                    Map<String, Integer> retroactiveClickCounts = new HashMap<>();
                    
                    for (Tuple2<String, Integer> user : blacklisted) {
                        System.out.println("   🔴 " + user._1 + " (Window click count: " + user._2 + ") - Adding to blacklist");
                        newBlacklistedUsernames.add(user._1);
                        
                        // Get how many clicks this user had in current period (before being blacklisted)
                        Integer clicksInPeriod = userClicksInCurrentPeriod.get(user._1);
                        if (clicksInPeriod != null) {
                            retroactiveClickCounts.put(user._1, clicksInPeriod);
                            System.out.println("   📊 User " + user._1 + " had " + clicksInPeriod + 
                                             " clicks in current period (will be reclassified)");
                        }
                    }
                    
                    // Update dynamic blacklist broadcast variable with retroactive data
                    updateDynamicBlacklistBroadcast(jssc, newBlacklistedUsernames, retroactiveClickCounts);
                }
                
                // Display all non-blacklisted user click statistics
                List<Tuple2<String, Integer>> allUsers = rdd.collect();
                for (Tuple2<String, Integer> user : allUsers) {
                    String status = user._2 > 10 ? " 🚨Exceeded" : " ✅Normal";
                    System.out.println("   User: " + user._1 + ", Click count: " + user._2 + status);
                }
                
                if (allUsers.isEmpty()) {
                    System.out.println("   No non-blacklisted user activity in this window");
                }
                
                long windowProcessingTime = System.currentTimeMillis() - windowStartTime;
                periodWindowProcessingTimeMs.addAndGet(windowProcessingTime);
                
                System.out.println("🕒 Window processing time: " + windowProcessingTime + "ms");
                if (windowProcessingTime > 1000) {
                    System.out.println("⚠️  High window processing latency: " + windowProcessingTime + "ms (target: < 1000ms)");
                }
                System.out.println("====================================\n");
            }
        });
        
        // This ensures the updated blacklist is used
        userLogDStream.foreachRDD(rdd -> {
            long batchStartTime = System.currentTimeMillis();
            
            // Capture LATEST broadcast variables
            final org.apache.spark.broadcast.Broadcast<Set<String>> currentInitialBL = initialBlacklistBroadcast;
            final org.apache.spark.broadcast.Broadcast<Set<String>> currentDynamicBL = dynamicBlacklistBroadcast;
            
            List<Tuple2<String, String>> logs = rdd.collect();
            int batchEventCount = logs.size();
            int batchBlacklistedCount = 0;
            int batchValidCount = 0;
            
            // Debug: Print current blacklist sizes
            int currentInitialSize = currentInitialBL != null ? currentInitialBL.value().size() : 0;
            int currentDynamicSize = currentDynamicBL != null ? currentDynamicBL.value().size() : 0;
            
            if (!logs.isEmpty()) {
                System.out.println("🔍 Batch Debug - Initial BL: " + currentInitialSize + 
                                 ", Dynamic BL: " + currentDynamicSize);
            }
            
            // Lists to hold valid and blacklisted logs
            List<String> validLogs = new ArrayList<>();
            List<String> blacklistedLogs = new ArrayList<>();
            
            for (Tuple2<String, String> tuple : logs) {
                String username = tuple._1;
                String log = tuple._2;
                
                // Check if user is blacklisted
                boolean isBlacklisted = false;
                String blacklistSource = "";
                
                if (currentInitialBL != null && currentInitialBL.value().contains(username)) {
                    isBlacklisted = true;
                    blacklistSource = "Initial";
                }
                if (currentDynamicBL != null && currentDynamicBL.value().contains(username)) {
                    isBlacklisted = true;
                    blacklistSource = blacklistSource.isEmpty() ? "Dynamic" : blacklistSource + "+Dynamic";
                }
                
                periodBlacklistChecks.incrementAndGet();
                
                if (isBlacklisted) {
                    batchBlacklistedCount++;
                    blacklistedLogs.add(log);
                    System.out.println("⛔ User " + username + " is in " + blacklistSource + " blacklist, cannot continue clicking!");
                    System.out.println("   📝 Blocked record: " + log);
                } else {
                    batchValidCount++;
                    validLogs.add(log);
                    
                    // ✨ NEW: Track valid user clicks in current period (before they might be blacklisted)
                    userClicksInCurrentPeriod.merge(username, 1, Integer::sum);
                    
                    System.out.println("✅ Allowing user " + username + " normal access");
                    System.out.println("   📝 Valid record: " + log);
                }
            }
            
            long batchProcessingTime = System.currentTimeMillis() - batchStartTime;
            
            // Update BOTH cumulative and period metrics
            cumulativeTotalEvents.addAndGet(batchEventCount);
            cumulativeBlacklistedEvents.addAndGet(batchBlacklistedCount);
            cumulativeValidEvents.addAndGet(batchValidCount);
            
            periodTotalEvents.addAndGet(batchEventCount);
            periodBlacklistedEvents.addAndGet(batchBlacklistedCount);
            periodValidEvents.addAndGet(batchValidCount);
            periodProcessingTimeMs.addAndGet(batchProcessingTime);
            periodMaxBatchProcessingTimeMs.updateAndGet(current -> Math.max(current, batchProcessingTime));
            
            if (batchEventCount > 0) {
                System.out.println("🕒 Batch processing time: " + batchProcessingTime + "ms, " +
                    "Events: " + batchEventCount + ", " +
                    "Blocked: " + batchBlacklistedCount + ", " +
                    "Allowed: " + batchValidCount);
                    
                // Print summary
                if (batchValidCount > 0) {
                    System.out.println("✅ Valid access count this batch: " + batchValidCount);
                }
                if (batchBlacklistedCount > 0) {
                    System.out.println("⛔ Blacklisted access count this batch: " + batchBlacklistedCount);
                }
            }
            
            // Report metrics periodically (this runs every batch, checks time internally)
            reportPerformanceMetrics();
        });
        
        // Start streaming
        jssc.start();
        System.out.println("╔════════════════════════════════════════════════════════════");
        System.out.println("║   🚀 TransformBlacklist Spark Streaming Application Started! ");
        System.out.println("╠════════════════════════════════════════════════════════════");
        System.out.println("║ 📊 Monitoring Rule: Users with >10 clicks in 1min auto-blacklisted ");
        System.out.println("║ 📈 Performance Monitoring: Enabled (report every 30s)      ");
        System.out.println("║ 🔧 Using broadcast variables for dynamic blacklist         ");
        System.out.println("║ ⛔ Blacklisted users get clear notification, not counted   ");
        System.out.println("║ 📊 Dual metrics: Period (30s) + Cumulative (lifetime)     ");
        System.out.println("║ 🔄 Retroactive classification: Enabled for accurate stats ");
        System.out.println("║                                                            ");
        System.out.println("║ 💡 Testing Method:                                         ");
        System.out.println("║    Enter username directly in netcat terminal (no timestamp)");
        System.out.println("║    Example input: tom                                      ");
        System.out.println("║    Quickly enter same username 10+ times to test dynamic blacklist");
        System.out.println("╚════════════════════════════════════════════════════════════\n");
        
        try {
            jssc.awaitTermination();
        } catch (Exception e) {
            System.err.println("Stream processing interrupted: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // Clean up resources
            if (initialBlacklistBroadcast != null) {
                initialBlacklistBroadcast.unpersist();
            }
            if (dynamicBlacklistBroadcast != null) {
                dynamicBlacklistBroadcast.unpersist();
            }
        }
    }
    
    public static void main(String[] args) {
        DistributedTransformBlacklist transformer = new DistributedTransformBlacklist();
        transformer.startStreaming();
    }
}