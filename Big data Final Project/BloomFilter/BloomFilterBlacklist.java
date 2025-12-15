package cn.spark.study.streaming;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.*;
import org.apache.spark.util.sketch.BloomFilter;
import scala.Tuple2;

import java.io.Serializable;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;

public class BloomFilterBlacklist implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String INITIAL_BLACKLIST_CSV_PATH = "hdfs:///data/blacklist.csv";
    
    // ==================== 真正的分布式流处理组件 ====================
    
    // Bloom Filter广播变量（在Executor端并行使用）
    private volatile org.apache.spark.broadcast.Broadcast<BloomFilter> initialBlacklistBloomFilterBroadcast;
    private volatile org.apache.spark.broadcast.Broadcast<BloomFilter> dynamicBlacklistBloomFilterBroadcast;
    
    // 黑名单集合广播变量（用于二次验证）
    private volatile org.apache.spark.broadcast.Broadcast<Set<String>> initialBlacklistSetBroadcast;
    private volatile org.apache.spark.broadcast.Broadcast<Set<String>> dynamicBlacklistSetBroadcast;
    
    private static final SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd_HH:mm:ss");
    
    // ==================== 性能指标 ====================
    // Cumulative metrics (never reset - for lifetime statistics)
    private AtomicLong cumulativeTotalEvents = new AtomicLong(0);
    private AtomicLong cumulativeBlacklistedEvents = new AtomicLong(0);
    private AtomicLong cumulativeValidEvents = new AtomicLong(0);
    
    // Period metrics (reset every 30s - for current period statistics)
    private AtomicLong periodTotalEvents = new AtomicLong(0);
    private AtomicLong periodBlacklistedEvents = new AtomicLong(0);
    private AtomicLong periodValidEvents = new AtomicLong(0);
    private AtomicLong periodBlacklistChecks = new AtomicLong(0);
    private AtomicLong periodProcessingTimeMs = new AtomicLong(0);
    private AtomicLong periodMaxBatchProcessingTimeMs = new AtomicLong(0);
    private AtomicLong periodWindowProcessingTimeMs = new AtomicLong(0);
    
    // Track user clicks in current period for retroactive classification
    private Map<String, Integer> userClicksInCurrentPeriod = new ConcurrentHashMap<>();
    
    // Timing tracking
    private long lastMetricsReportTime;
    private long applicationStartTime;
    
    // Blacklist update metrics
    private AtomicLong totalBlacklistUpdates = new AtomicLong(0);
    private AtomicLong totalUsersAddedToBlacklist = new AtomicLong(0);
    private AtomicLong totalRetroactiveReclassifications = new AtomicLong(0);
    
    // Bloom Filter specific metrics
    private AtomicLong bloomFilterFalsePositives = new AtomicLong(0);
    
    // ==================== Bloom Filter配置 ====================
    private static final long EXPECTED_ITEMS = 100000;
    private static final double FALSE_POSITIVE_RATE = 0.01;
    
    /**
     * 初始化黑名单系统
     */
    private void initializeBlacklistSystem(JavaStreamingContext jssc) {
        long startTime = System.currentTimeMillis();
        try {
            // 1. 从HDFS加载初始黑名单
            JavaRDD<String> csvData = jssc.sparkContext().textFile(INITIAL_BLACKLIST_CSV_PATH);
            
            // 2. 解析CSV文件
            JavaPairRDD<String, Boolean> blacklistRDD = csvData
                .filter(line -> line != null && !line.trim().isEmpty())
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
            
            // 3. 收集黑名单用户
            Set<String> initialBlacklistSet = new HashSet<>();
            List<Tuple2<String, Boolean>> blacklistList = blacklistRDD.collect();
            for (Tuple2<String, Boolean> tuple : blacklistList) {
                if (tuple._2) {
                    initialBlacklistSet.add(tuple._1);
                }
            }
            
            // 4. 创建Bloom Filter
            BloomFilter initialBloomFilter = BloomFilter.create(EXPECTED_ITEMS, FALSE_POSITIVE_RATE);
            for (String username : initialBlacklistSet) {
                initialBloomFilter.put(username);
            }
            
            // 5. 创建广播变量
            initialBlacklistBloomFilterBroadcast = jssc.sparkContext().broadcast(initialBloomFilter);
            initialBlacklistSetBroadcast = jssc.sparkContext().broadcast(initialBlacklistSet);
            
            // 6. 初始化动态黑名单
            BloomFilter dynamicBloomFilter = BloomFilter.create(EXPECTED_ITEMS, FALSE_POSITIVE_RATE);
            Set<String> dynamicBlacklistSet = new HashSet<>();
            
            dynamicBlacklistBloomFilterBroadcast = jssc.sparkContext().broadcast(dynamicBloomFilter);
            dynamicBlacklistSetBroadcast = jssc.sparkContext().broadcast(dynamicBlacklistSet);
            
            long loadTime = System.currentTimeMillis() - startTime;
            System.out.println("✅ Real-time Blacklist System Initialized");
            System.out.println("   • Initial blacklist users: " + initialBlacklistSet.size());
            System.out.println("   • Bloom Filter capacity: " + EXPECTED_ITEMS);
            System.out.println("   • False positive rate: " + (FALSE_POSITIVE_RATE * 100) + "%");
            System.out.println("   • Initialization time: " + loadTime + "ms");
            
        } catch (Exception e) {
            System.err.println("❌ Failed to initialize blacklist system: " + e.getMessage());
            e.printStackTrace();
            
            // 创建空的Bloom Filter作为后备
            BloomFilter emptyBloomFilter = BloomFilter.create(1000, 0.01);
            Set<String> emptySet = new HashSet<>();
            
            initialBlacklistBloomFilterBroadcast = jssc.sparkContext().broadcast(emptyBloomFilter);
            initialBlacklistSetBroadcast = jssc.sparkContext().broadcast(emptySet);
            
            dynamicBlacklistBloomFilterBroadcast = jssc.sparkContext().broadcast(emptyBloomFilter);
            dynamicBlacklistSetBroadcast = jssc.sparkContext().broadcast(emptySet);
        }
    }
    
    /**
     * 更新动态黑名单（线程安全）
     */
    private synchronized void updateDynamicBlacklist(
            JavaStreamingContext jssc,
            List<String> newBlacklistedUsers,
            Map<String, Integer> retroactiveClickCounts) {
        
        if (newBlacklistedUsers == null || newBlacklistedUsers.isEmpty()) {
            return;
        }
        
        long startTime = System.currentTimeMillis();
        
        // 1. 获取当前的动态黑名单
        Set<String> currentDynamicSet = new HashSet<>(dynamicBlacklistSetBroadcast.value());
        
        // 2. 添加新用户
        int beforeSize = currentDynamicSet.size();
        currentDynamicSet.addAll(newBlacklistedUsers);
        int afterSize = currentDynamicSet.size();
        int actualNewUsers = afterSize - beforeSize;
        
        if (actualNewUsers == 0) {
            return;
        }
        
        // 3. 创建新的Bloom Filter（包含所有用户）
        BloomFilter newDynamicBloomFilter = BloomFilter.create(
            Math.max(EXPECTED_ITEMS, currentDynamicSet.size() * 2),
            FALSE_POSITIVE_RATE
        );
        
        for (String username : currentDynamicSet) {
            newDynamicBloomFilter.put(username);
        }
        
        // 4. 更新广播变量
        dynamicBlacklistBloomFilterBroadcast.unpersist();
        dynamicBlacklistSetBroadcast.unpersist();
        
        dynamicBlacklistBloomFilterBroadcast = jssc.sparkContext().broadcast(newDynamicBloomFilter);
        dynamicBlacklistSetBroadcast = jssc.sparkContext().broadcast(currentDynamicSet);
        
        long updateTime = System.currentTimeMillis() - startTime;
        
        // 5. 更新指标
        totalBlacklistUpdates.incrementAndGet();
        totalUsersAddedToBlacklist.addAndGet(actualNewUsers);
        
        // 6. 处理回溯重分类
        int totalRetroactiveClicks = 0;
        for (String username : newBlacklistedUsers) {
            Integer previousValidClicks = retroactiveClickCounts.get(username);
            if (previousValidClicks != null && previousValidClicks > 0) {
                totalRetroactiveClicks += previousValidClicks;
            }
        }
        
        if (totalRetroactiveClicks > 0) {
            // 将这些点击从有效重分类为黑名单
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
    
    private String formatLogWithTimestamp(String username) {
        return dateFormat.format(new Date()) + " " + username.trim();
    }
    
    /**
     * 性能报告
     */

/**
 * 性能报告
 */
private void reportPerformanceMetrics() {
    long currentTime = System.currentTimeMillis();
    long timeSinceLastReport = currentTime - lastMetricsReportTime;
    
    // Report every 30 seconds
    if (timeSinceLastReport >= 30000) {
        // ✨ 修改：在重置之前获取周期统计（包括当前正在处理的批次）
        long periodEvents = periodTotalEvents.get();
        long periodBlacklisted = periodBlacklistedEvents.get();
        long periodValid = periodValidEvents.get();
        long periodChecks = periodBlacklistChecks.get();
        long periodProcTime = periodProcessingTimeMs.get();
        long maxBatchTime = periodMaxBatchProcessingTimeMs.get();
        long windowProcTime = periodWindowProcessingTimeMs.get();
        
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
            periodProcTime / periodEvents : 0;
        long avgWindowTime = totalBlacklistUpdates.get() > 0 ? 
            windowProcTime / totalBlacklistUpdates.get() : 0;
        
        // Get blacklist sizes
        int initialBlacklistSize = 0;
        int dynamicBlacklistSize = 0;
        try {
            if (initialBlacklistSetBroadcast != null) {
                initialBlacklistSize = initialBlacklistSetBroadcast.value().size();
            }
            if (dynamicBlacklistSetBroadcast != null) {
                dynamicBlacklistSize = dynamicBlacklistSetBroadcast.value().size();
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
        System.out.println("║          📊 Performance Metrics Report (Bloom Filter)      ║");
        System.out.println("╠═══════════════════════════════════════════════════════════════════");
        System.out.println("║ 📈 PERIOD Statistics (Last " + (timeSinceLastReport/1000) + "s):                                  ");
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
        System.out.println("║    • Bloom Filter False Positives: " + String.format("%-31d", bloomFilterFalsePositives.get()) + "       ");
        System.out.println("║                                                            ");
        System.out.println("║ 🛡️  Blacklist Status (with Bloom Filters):                  ");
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
            System.out.println("ℹ️  Info: No events in last " + (timeSinceLastReport/1000) + "s period (showing cumulative stats)");
        }
        
        System.out.println();
        
        // ✨ 关键修改：在显示完报告后才重置周期指标
        periodTotalEvents.set(0);
        periodBlacklistedEvents.set(0);
        periodValidEvents.set(0);
        periodBlacklistChecks.set(0);
        periodProcessingTimeMs.set(0);
        periodMaxBatchProcessingTimeMs.set(0);
        periodWindowProcessingTimeMs.set(0);
        
        // Clear user click tracking for new period
        userClicksInCurrentPeriod.clear();
        
        lastMetricsReportTime = currentTime;
    }
}

    /**
     * 启动真正的实时流处理系统
     */
    public void startStreaming() {
        // ==================== 1. Spark配置 ====================
        SparkConf conf = new SparkConf()
            .setAppName("RealTimeBloomFilterBlacklist")
            .setMaster("local[2]")
            .set("spark.streaming.backpressure.enabled", "true")
            .set("spark.streaming.blockInterval", "200ms")
            .set("spark.streaming.receiver.maxRate", "1000")
            .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer");
        
        // ==================== 2. 创建StreamingContext ====================
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Durations.seconds(5));
        jssc.sparkContext().setLogLevel("WARN");
        
        // ==================== 3. 初始化时间跟踪 ====================
        lastMetricsReportTime = System.currentTimeMillis();
        applicationStartTime = System.currentTimeMillis();
        
        // ==================== 4. 初始化黑名单系统 ====================
        initializeBlacklistSystem(jssc);
        
        // ==================== 5. 创建输入流 ====================
        JavaReceiverInputDStream<String> rawInputDStream = jssc.socketTextStream("localhost", 9999);
        
        // Add timestamp to input usernames
        JavaDStream<String> formattedLogDStream = rawInputDStream.map(username -> {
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
        
        // ==================== 6. 阶段1：实时黑名单过滤（分布式执行） ====================
        JavaPairDStream<String, Integer> nonBlacklistedUserClickCountDStream = userLogDStream
            .transformToPair(rdd -> {
                // 在Driver端获取广播变量引用
                final org.apache.spark.broadcast.Broadcast<BloomFilter> dynamicBloomFilterBC = 
                    dynamicBlacklistBloomFilterBroadcast;
                final org.apache.spark.broadcast.Broadcast<BloomFilter> initialBloomFilterBC = 
                    initialBlacklistBloomFilterBroadcast;
                final org.apache.spark.broadcast.Broadcast<Set<String>> dynamicSetBC = 
                    dynamicBlacklistSetBroadcast;
                final org.apache.spark.broadcast.Broadcast<Set<String>> initialSetBC = 
                    initialBlacklistSetBroadcast;
                
                // 这个filter操作在Executor端并行执行
                return rdd.filter(tuple -> {
                    String username = tuple._1;
                    
                    // 获取广播变量的值
                    BloomFilter dynamicBloomFilter = dynamicBloomFilterBC.value();
                    BloomFilter initialBloomFilter = initialBloomFilterBC.value();
                    Set<String> dynamicSet = dynamicSetBC.value();
                    Set<String> initialSet = initialSetBC.value();
                    
                    // 检查动态黑名单Bloom Filter
                    if (dynamicBloomFilter.mightContain(username)) {
                        // 二次验证（防止Bloom Filter误判）
                        if (dynamicSet.contains(username)) {
                            return false; // 黑名单用户，过滤掉
                        }
                    }
                    
                    // 检查初始黑名单Bloom Filter
                    if (initialBloomFilter.mightContain(username)) {
                        if (initialSet.contains(username)) {
                            return false; // 黑名单用户，过滤掉
                        }
                    }
                    
                    return true; // 保留非黑名单用户
                }).mapToPair(tuple -> new Tuple2<>(tuple._1, 1));
            });
        
        // ==================== 7. 阶段2：高频用户检测（使用滑动窗口） ====================
        JavaPairDStream<String, Integer> userClickCountsWindowed = nonBlacklistedUserClickCountDStream
            .reduceByKeyAndWindow(
                (v1, v2) -> v1 + v2,
                Durations.minutes(1),
                Durations.seconds(5)
            );
        
        // ==================== 8. 阶段3：检测并处理高频用户 ====================
        userClickCountsWindowed.foreachRDD((rdd, time) -> {
            long windowStartTime = System.currentTimeMillis();
            
            long windowEventCount = rdd.count();
            
            if (windowEventCount > 0) {
                System.out.println("\n=== Time Window Statistics (Non-blacklisted users only): " + time + " ===");
                
                // 检测超过10次点击的用户
                JavaPairRDD<String, Integer> highFreqUsers = rdd.filter(tuple -> tuple._2 > 10);
                
                long newBlacklistCount = highFreqUsers.count();
                if (newBlacklistCount > 0) {
                    System.out.println("🚨 Found " + newBlacklistCount + " high-frequency access users, automatically adding to blacklist:");
                    
                    // 收集高频用户
                    List<Tuple2<String, Integer>> blacklisted = highFreqUsers.collect();
                    List<String> newBlacklistedUsernames = new ArrayList<>();
                    
                    // Collect retroactive click counts from current period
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
                    
                    // 实时更新动态黑名单
                    if (!newBlacklistedUsernames.isEmpty()) {
                        updateDynamicBlacklist(jssc, newBlacklistedUsernames, retroactiveClickCounts);
                    }
                }
                
                // Display all non-blacklisted user click statistics
                List<Tuple2<String, Integer>> allUsers = rdd.collect();
                for (Tuple2<String, Integer> user : allUsers) {
                    String status = user._2 > 10 ? " 🚨Exceeded" : " ✅Normal";
                    System.out.println("   User: " + user._1 + ", Click count: " + user._2 + status);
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
        
        // ==================== 9. 阶段4：处理输入和输出统计 ====================
        userLogDStream.foreachRDD(rdd -> {
            long batchStartTime = System.currentTimeMillis();
            
            // Capture LATEST broadcast variables
            final org.apache.spark.broadcast.Broadcast<BloomFilter> currentDynamicBloomFilterBC = 
                dynamicBlacklistBloomFilterBroadcast;
            final org.apache.spark.broadcast.Broadcast<BloomFilter> currentInitialBloomFilterBC = 
                initialBlacklistBloomFilterBroadcast;
            final org.apache.spark.broadcast.Broadcast<Set<String>> currentDynamicSetBC = 
                dynamicBlacklistSetBroadcast;
            final org.apache.spark.broadcast.Broadcast<Set<String>> currentInitialSetBC = 
                initialBlacklistSetBroadcast;
            
            List<Tuple2<String, String>> logs = rdd.collect();
            int batchEventCount = logs.size();
            int batchBlacklistedCount = 0;
            int batchValidCount = 0;
            
            // Debug: Print current blacklist sizes
            int currentInitialSize = currentInitialSetBC != null ? currentInitialSetBC.value().size() : 0;
            int currentDynamicSize = currentDynamicSetBC != null ? currentDynamicSetBC.value().size() : 0;
            
            if (!logs.isEmpty()) {
                System.out.println("🔍 Batch Debug - Initial BL: " + currentInitialSize + 
                                 ", Dynamic BL: " + currentDynamicSize);
            }
            
            for (Tuple2<String, String> tuple : logs) {
                String username = tuple._1;
                String log = tuple._2;
                
                // Get broadcast variable values
                BloomFilter dynamicBloomFilter = currentDynamicBloomFilterBC.value();
                BloomFilter initialBloomFilter = currentInitialBloomFilterBC.value();
                Set<String> dynamicSet = currentDynamicSetBC.value();
                Set<String> initialSet = currentInitialSetBC.value();
                
                // Check if user is blacklisted
                boolean isBlacklisted = false;
                String blacklistSource = "";
                
                // Check dynamic blacklist Bloom Filter
                if (dynamicBloomFilter.mightContain(username)) {
                    if (dynamicSet.contains(username)) {
                        isBlacklisted = true;
                        blacklistSource = "Dynamic";
                    } else {
                        bloomFilterFalsePositives.incrementAndGet();
                    }
                }
                
                // Check initial blacklist Bloom Filter
                if (!isBlacklisted && initialBloomFilter.mightContain(username)) {
                    if (initialSet.contains(username)) {
                        isBlacklisted = true;
                        blacklistSource = blacklistSource.isEmpty() ? "Initial" : blacklistSource + "+Initial";
                    } else {
                        bloomFilterFalsePositives.incrementAndGet();
                    }
                }
                
                periodBlacklistChecks.incrementAndGet();
                
                if (isBlacklisted) {
                    batchBlacklistedCount++;
                    System.out.println("⛔ User " + username + " is in " + blacklistSource + " blacklist, cannot continue clicking!");
                    System.out.println("   📝 Blocked record: " + log);
                } else {
                    batchValidCount++;
                    
                    // Track valid user clicks in current period (before they might be blacklisted)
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
        
        // ==================== 10. 启动系统 ====================
        jssc.start();
        
        System.out.println("\n╔════════════════════════════════════════════════════════════");
        System.out.println("║   🚀 Bloom Filter Blacklist Spark Streaming Started!    ");
        System.out.println("╠════════════════════════════════════════════════════════════");
        System.out.println("║ 📊 Monitoring Rule: Users with >10 clicks in 1min auto-blacklisted ");
        System.out.println("║ 📈 Performance Monitoring: Enabled (report every 30s)      ");
        System.out.println("║ 🔧 Using Bloom Filters + broadcast for dynamic blacklist  ");
        System.out.println("║ ⛔ Blacklisted users get clear notification, not counted   ");
        System.out.println("║ 📊 Dual metrics: Period (30s) + Cumulative (lifetime)     ");
        System.out.println("║ 🔄 Retroactive classification: Enabled for accurate stats ");
        System.out.println("║ 🌸 Bloom Filter FP rate: " + (FALSE_POSITIVE_RATE * 100) + "%                         ");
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
            // 清理资源
            if (initialBlacklistBloomFilterBroadcast != null) {
                initialBlacklistBloomFilterBroadcast.unpersist();
            }
            if (dynamicBlacklistBloomFilterBroadcast != null) {
                dynamicBlacklistBloomFilterBroadcast.unpersist();
            }
            if (initialBlacklistSetBroadcast != null) {
                initialBlacklistSetBroadcast.unpersist();
            }
            if (dynamicBlacklistSetBroadcast != null) {
                dynamicBlacklistSetBroadcast.unpersist();
            }
        }
    }
    
    public static void main(String[] args) {
        BloomFilterBlacklist system = new BloomFilterBlacklist();
        system.startStreaming();
    }
}