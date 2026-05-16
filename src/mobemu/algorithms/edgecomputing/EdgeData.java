package mobemu.algorithms.edgecomputing;

import java.util.HashSet;
import java.util.Set;

/**
 * Represents a data item in the edge computing environment.
 * Data items are produced by nodes and may be required by tasks.
 * Tracking which nodes hold a copy enables data-locality-aware placement.
 *
 * @author cciulacu
 */
public class EdgeData {

    private static int dataCounter = 0;

    private final int id;
    private final int ownerID;
    private final double sizeMB;
    private final int topicTag;
    private final long creationTime;
    private final Set<Integer> holders;

    public EdgeData(int ownerID, double sizeMB, int topicTag, long creationTime) {
        this.id = dataCounter++;
        this.ownerID = ownerID;
        this.sizeMB = sizeMB;
        this.topicTag = topicTag;
        this.creationTime = creationTime;
        this.holders = new HashSet<>();
        this.holders.add(ownerID);
    }

    /**
     * Registers a node as holding a copy of this data.
     *
     * @param nodeID the node that now has this data
     */
    public void addHolder(int nodeID) {
        holders.add(nodeID);
    }

    /**
     * Checks whether a specific node holds this data.
     *
     * @param nodeID node to check
     * @return true if the node has this data
     */
    public boolean isHeldBy(int nodeID) {
        return holders.contains(nodeID);
    }

    /**
     * Computes the transfer time to send this data at a given speed.
     *
     * @param transferSpeedMBps speed in MB/s
     * @return transfer duration in ms
     */
    public long getTransferDuration(double transferSpeedMBps) {
        return (long) Math.ceil((sizeMB / transferSpeedMBps) * 1000);
    }


    public int getId() { return id; }
    public int getOwnerID() { return ownerID; }
    public double getSizeMB() { return sizeMB; }
    public int getTopicTag() { return topicTag; }
    public long getCreationTime() { return creationTime; }
    public Set<Integer> getHolders() { return holders; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof EdgeData)) return false;
        return this.id == ((EdgeData) o).id;
    }

    @Override
    public int hashCode() {
        return Integer.hashCode(id);
    }

    public static void resetCounter() {
        dataCounter = 0;
    }
}
