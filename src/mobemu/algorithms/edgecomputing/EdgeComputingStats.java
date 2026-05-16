package mobemu.algorithms.edgecomputing;

import java.util.ArrayList;
import java.util.List;

/**
 * Collects and computes statistics for an edge computing simulation run.
 * Designed for comparing P2P vs Master-Worker architectures on the same metrics.
 *
 * @author cciulacu
 */
public class EdgeComputingStats {

    private final String architectureName;

    // --- Counters ---

    public int tasksGenerated = 0;
    public int tasksCompleted = 0;
    public int tasksExpired = 0;
    public int tasksExecutedLocally = 0;
    public int tasksOffloaded = 0;
    public int dataTransfers = 0;
    public double totalDataTransferredMB = 0;
    public int batteryDepletions = 0;


    private final List<Long> completionLatencies = new ArrayList<>();
    private final List<Integer> tasksPerNode = new ArrayList<>();
    public int dataLocalityHits = 0;

    public EdgeComputingStats(String architectureName) {
        this.architectureName = architectureName;
    }

    /**
     * Records a completed task's latency.
     *
     * @param latencyMs completion latency in ms
     */
    public void recordCompletion(long latencyMs) {
        tasksCompleted++;
        completionLatencies.add(latencyMs);
    }

    /**
     * Records the task count for a node (call once per node after simulation).
     *
     * @param count number of tasks executed by a node
     */
    public void recordNodeTaskCount(int count) {
        tasksPerNode.add(count);
    }

    // --- Computed metrics ---

    public double getCompletionRate() {
        return tasksGenerated > 0 ? (double) tasksCompleted / tasksGenerated : 0;
    }

    public double getExpirationRate() {
        return tasksGenerated > 0 ? (double) tasksExpired / tasksGenerated : 0;
    }

    public double getOffloadingRate() {
        return tasksGenerated > 0 ? (double) tasksOffloaded / tasksGenerated : 0;
    }

    public double getDataLocalityRate() {
        return tasksOffloaded > 0 ? (double) dataLocalityHits / tasksOffloaded : 0;
    }

    public double getAverageLatency() {
        if (completionLatencies.isEmpty()) return 0;
        long sum = 0;
        for (long l : completionLatencies) sum += l;
        return (double) sum / completionLatencies.size();
    }

    public double getLoadBalanceStdDev() {
        if (tasksPerNode.isEmpty()) return 0;
        double mean = 0;
        for (int c : tasksPerNode) mean += c;
        mean /= tasksPerNode.size();

        double variance = 0;
        for (int c : tasksPerNode) variance += (c - mean) * (c - mean);
        variance /= tasksPerNode.size();

        return Math.sqrt(variance);
    }

    public void printSummary() {
        System.out.println("=== " + architectureName + " ===");
        System.out.println("Tasks generated:       " + tasksGenerated);
        System.out.println("Tasks completed:       " + tasksCompleted);
        System.out.println("Tasks expired:         " + tasksExpired);
        System.out.println("Completion rate:       " + String.format("%.4f", getCompletionRate()));
        System.out.println("Expiration rate:       " + String.format("%.4f", getExpirationRate()));
        System.out.println("Offloading rate:       " + String.format("%.4f", getOffloadingRate()));
        System.out.println("Data locality rate:    " + String.format("%.4f", getDataLocalityRate()));
        System.out.println("Avg latency (ms):      " + String.format("%.2f", getAverageLatency()));
        System.out.println("Load balance (stddev): " + String.format("%.2f", getLoadBalanceStdDev()));
        System.out.println("Data transferred (MB): " + String.format("%.2f", totalDataTransferredMB));
        System.out.println("Battery depletions:    " + batteryDepletions);
        System.out.println();
    }

    public String getArchitectureName() {
        return architectureName;
    }
}
