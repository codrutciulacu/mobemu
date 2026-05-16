package mobemu.algorithms.edgecomputing;

/**
 * Represents the computational resource profile of an edge device.
 * Used by both P2P and Master-Worker architectures to model heterogeneous devices.
 *
 * @author cciulacu
 */
public class ResourceProfile {

    private final String deviceName;
    private final double megaCycleDuration;
    private final double totalMemoryMB;
    private final double totalStorageMB;
    private double availableMemoryMB;
    private double availableStorageMB;
    private int activeTaskCount;
    private final int maxConcurrentTasks;

    public ResourceProfile(String deviceName, double megaCycleDuration, double totalMemoryMB,
                           double totalStorageMB, int maxConcurrentTasks) {
        this.deviceName = deviceName;
        this.megaCycleDuration = megaCycleDuration;
        this.totalMemoryMB = totalMemoryMB;
        this.totalStorageMB = totalStorageMB;
        this.availableMemoryMB = totalMemoryMB;
        this.availableStorageMB = totalStorageMB;
        this.activeTaskCount = 0;
        this.maxConcurrentTasks = maxConcurrentTasks;
    }

    /**
     * Checks whether this device can accept a task with the given requirements.
     *
     * @param task the task to check
     * @return true if the device has enough resources
     */
    public boolean canAcceptTask(EdgeTask task) {
        return activeTaskCount < maxConcurrentTasks
                && availableMemoryMB >= task.getMemoryRequired();
    }

    /**
     * Reserves resources for a task.
     *
     * @param task the task being assigned
     */
    public void allocateTask(EdgeTask task) {
        availableMemoryMB -= task.getMemoryRequired();
        activeTaskCount++;
    }

    /**
     * Releases resources after a task completes.
     *
     * @param task the completed task
     */
    public void releaseTask(EdgeTask task) {
        availableMemoryMB = Math.min(totalMemoryMB, availableMemoryMB + task.getMemoryRequired());
        activeTaskCount = Math.max(0, activeTaskCount - 1);
    }

    /**
     * Computes a normalized resource availability score in [0, 1].
     * Higher means more resources available.
     *
     * @return resource availability score
     */
    public double getAvailabilityScore() {
        double memoryRatio = availableMemoryMB / totalMemoryMB;
        double taskSlotRatio = 1.0 - ((double) activeTaskCount / maxConcurrentTasks);
        return (memoryRatio + taskSlotRatio) / 2.0;
    }


    public String getDeviceName() { return deviceName; }
    public double getMegaCycleDuration() { return megaCycleDuration; }
    public double getTotalMemoryMB() { return totalMemoryMB; }
    public double getAvailableMemoryMB() { return availableMemoryMB; }
    public double getTotalStorageMB() { return totalStorageMB; }
    public double getAvailableStorageMB() { return availableStorageMB; }
    public int getActiveTaskCount() { return activeTaskCount; }
    public int getMaxConcurrentTasks() { return maxConcurrentTasks; }


    public static ResourceProfile smartphone() {
        return new ResourceProfile("Smartphone", 0.535, 2048, 16384, 3);
    }

    public static ResourceProfile tablet() {
        return new ResourceProfile("Tablet", 0.476, 3072, 32768, 4);
    }

    public static ResourceProfile edgeServer() {
        return new ResourceProfile("Edge Server", 0.303, 8192, 131072, 10);
    }
}
