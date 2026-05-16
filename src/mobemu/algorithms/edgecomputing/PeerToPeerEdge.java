package mobemu.algorithms.edgecomputing;

import java.util.Iterator;
import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Peer-to-peer architecture for context-aware data and task placement in edge computing.
 *
 * Each node makes autonomous, decentralized decisions about task offloading and data
 * placement. Pending tasks sit in the unsubmitted queue rather than self-admitting,
 * giving them a window to be offloaded to a better-suited peer. When a peer is
 * encountered, the node iterates its own pending tasks and hands each off if the peer
 * outscores the local node by a margin (and the contact window covers data transfer).
 * Tasks whose deadline falls inside an urgency buffer self-admit, so an unreachable
 * better peer doesn't cause work to starve.
 *
 * Scoring inputs: resource availability, data locality, current load.
 *
 * @author cciulacu
 */
public class PeerToPeerEdge extends EdgeNodeBase {

    private static final double LINK_SPEED_MBPS = 3.0;
    private static final double LOCALITY_BONUS = 0.5;
    private static final double LOAD_PENALTY = 0.05;
    /** Minimum score advantage required before a task migrates to a peer. */
    private static final double HANDOFF_MARGIN = 0.1;
    /** When a task's remaining slack drops below this, execute locally rather than wait. */
    private static final long SELF_ADMIT_BUFFER_MS = 60L * 60L * 1000L; // 1 hour

    public PeerToPeerEdge(int id, int nodes, Context context, boolean[] socialNetwork,
                          int dataMemorySize, int exchangeHistorySize, long seed,
                          long traceStart, long traceEnd, ResourceProfile resourceProfile,
                          EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd, resourceProfile, stats);
    }

    @Override
    public String getName() {
        return "P2P Edge Computing";
    }

    /** Defer placement — give peer encounters a chance to claim tasks first. */
    @Override
    protected boolean autoPlaceLocally() {
        return false;
    }

    @Override
    protected void onTick(long currentTime, long sampleTime) {
        super.onTick(currentTime, sampleTime);

        // Urgency-based self-admission: tasks getting close to their deadline
        // shouldn't keep waiting for a hypothetical better peer.
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            long slack = task.getDeadline() - currentTime;
            if (slack <= SELF_ADMIT_BUFFER_MS && canExecuteLocally(task)) {
                resourceProfile.allocateTask(task);
                executingTasks.add(task);
                stats.tasksExecutedLocally++;
                it.remove();
            }
        }
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof PeerToPeerEdge)) return;
        PeerToPeerEdge peer = (PeerToPeerEdge) encounteredNode;

        long remainingContact = contactDuration;
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();

            long transferMs = task.getTransferDuration(LINK_SPEED_MBPS);
            if (transferMs > remainingContact) continue;

            if (!peer.getResourceProfile().canAcceptTask(task)) continue;

            double selfScore = scoreFor(task, this);
            double peerScore = scoreFor(task, peer);
            if (peerScore <= selfScore + HANDOFF_MARGIN) continue;

            it.remove();
            peer.acceptAssignment(task);
            task.incrementHops();

            boolean locality = peer.getLocalDataIds().contains(task.getRequiredDataId());
            if (locality) stats.dataLocalityHits++;
            stats.tasksOffloaded++;
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remainingContact -= transferMs;
        }
    }

    private static double scoreFor(EdgeTask task, PeerToPeerEdge node) {
        boolean hasData = node.getLocalDataIds().contains(task.getRequiredDataId());
        return node.getResourceProfile().getAvailabilityScore()
                + (hasData ? LOCALITY_BONUS : 0.0)
                - LOAD_PENALTY * node.getExecutingCount();
    }
}
