package mobemu.algorithms.edgecomputing;

/**
 * Represents a computational task in an edge computing environment.
 * Tasks have resource requirements, data dependencies, and deadlines.
 * Shared between P2P and Master-Worker architectures for fair comparison.
 *
 * @author cciulacu
 */
public class EdgeTask implements Comparable<EdgeTask> {

    private static int taskCounter = 0;

    private final int id;
    private final int ownerID;
    private final TaskSize size;
    private final long creationTime;
    private final long deadline;
    private final double cpuRequired;
    private final double memoryRequired;
    private final double inputDataSize;
    private final double outputDataSize;
    private final int requiredDataId;
    private double remainingTime;
    private int executorID;
    private boolean completed;
    private long completionTime;
    private int hops;

    public enum TaskSize {
        SMALL(1.0, 10, 0.5, 0.1),
        MEDIUM(10.0, 50, 2.0, 0.5),
        LARGE(100.0, 200, 10.0, 2.0);

        public final double cpuMegaCycles;
        public final double memoryMB;
        public final double inputMB;
        public final double outputMB;

        TaskSize(double cpuMegaCycles, double memoryMB, double inputMB, double outputMB) {
            this.cpuMegaCycles = cpuMegaCycles;
            this.memoryMB = memoryMB;
            this.inputMB = inputMB;
            this.outputMB = outputMB;
        }
    }

    public EdgeTask(int ownerID, TaskSize size, long creationTime, long deadline, int requiredDataId) {
        this.id = taskCounter++;
        this.ownerID = ownerID;
        this.size = size;
        this.creationTime = creationTime;
        this.deadline = deadline;
        this.cpuRequired = size.cpuMegaCycles;
        this.memoryRequired = size.memoryMB;
        this.inputDataSize = size.inputMB;
        this.outputDataSize = size.outputMB;
        this.requiredDataId = requiredDataId;
        this.remainingTime = Double.MIN_VALUE;
        this.executorID = -1;
        this.completed = false;
        this.completionTime = -1;
        this.hops = 0;
    }

    /**
     * Executes one tick of this task on the given resource profile.
     *
     * @param profile   resource profile of the executing device
     * @param sampleTime duration of one simulation tick (ms)
     * @param executorID ID of the executing node
     * @return true if the task finished during this tick
     */
    public boolean execute(ResourceProfile profile, long sampleTime, int executorID) {
        this.executorID = executorID;

        if (remainingTime == Double.MIN_VALUE) {
            remainingTime = computeExecutionTime(profile);
        }

        remainingTime -= sampleTime;

        if (remainingTime <= 0) {
            completed = true;
            return true;
        }
        return false;
    }

    /**
     * Computes how long this task takes on the given device.
     *
     * @param profile device resource profile
     * @return execution time in ms
     */
    public double computeExecutionTime(ResourceProfile profile) {
        return cpuRequired * profile.getMegaCycleDuration();
    }

    /**
     * Computes the transfer time for sending this task's input data.
     *
     * @param transferSpeedMBps transfer speed in MB/s
     * @return transfer duration in ms
     */
    public long getTransferDuration(double transferSpeedMBps) {
        return (long) Math.ceil((inputDataSize / transferSpeedMBps) * 1000);
    }

    /**
     * Computes the transfer time for receiving this task's result.
     *
     * @param transferSpeedMBps transfer speed in MB/s
     * @return transfer duration in ms
     */
    public long getResultTransferDuration(double transferSpeedMBps) {
        return (long) Math.ceil((outputDataSize / transferSpeedMBps) * 1000);
    }

    public boolean isExpired(long currentTime) {
        return currentTime > deadline;
    }

    public boolean hasStarted() {
        return remainingTime != Double.MIN_VALUE;
    }

    public void markCompleted(long completionTime) {
        this.completed = true;
        this.remainingTime = 0;
        this.completionTime = completionTime;
    }

    public void incrementHops() {
        this.hops++;
    }

    public int getId() { return id; }
    public int getOwnerID() { return ownerID; }
    public TaskSize getSize() { return size; }
    public long getCreationTime() { return creationTime; }
    public long getDeadline() { return deadline; }
    public double getCpuRequired() { return cpuRequired; }
    public double getMemoryRequired() { return memoryRequired; }
    public double getInputDataSize() { return inputDataSize; }
    public double getOutputDataSize() { return outputDataSize; }
    public int getRequiredDataId() { return requiredDataId; }
    public int getExecutorID() { return executorID; }
    public boolean isCompleted() { return completed; }
    public long getCompletionTime() { return completionTime; }
    public int getHops() { return hops; }

    public long getLatency() {
        return completed ? completionTime - creationTime : -1;
    }

    @Override
    public int compareTo(EdgeTask other) {
        int deadlineCmp = Long.compare(this.deadline, other.deadline);
        return deadlineCmp != 0 ? deadlineCmp : Integer.compare(this.id, other.id);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof EdgeTask)) return false;
        return this.id == ((EdgeTask) o).id;
    }

    @Override
    public int hashCode() {
        return Integer.hashCode(id);
    }

    public static void resetCounter() {
        taskCounter = 0;
    }
}
