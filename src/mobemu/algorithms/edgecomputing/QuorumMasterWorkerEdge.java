package mobemu.algorithms.edgecomputing;

import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Master-Worker with a quorum of K master nodes, matching the dissertation's
 * proposed design (Section 3). Master state and protocol are delegated to
 * {@link MasterCoordinator}; this class is just the dispatching shell.
 *
 * Failure mode: the system continues to function as long as at least one master
 * remains reachable.
 *
 * @author cciulacu
 */
public class QuorumMasterWorkerEdge extends EdgeNodeBase {

    private final boolean isMaster;
    private final MasterCoordinator master;

    public QuorumMasterWorkerEdge(int id, int nodes, Context context, boolean[] socialNetwork,
                                  int dataMemorySize, int exchangeHistorySize, long seed,
                                  long traceStart, long traceEnd, ResourceProfile resourceProfile,
                                  boolean isMaster, EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd, resourceProfile, stats);
        this.isMaster = isMaster;
        this.master = isMaster ? new MasterCoordinator(stats) : null;
    }

    @Override
    public String getName() {
        return "Quorum Master-Worker Edge Computing";
    }

    @Override
    protected boolean autoPlaceLocally() {
        return isMaster;
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof QuorumMasterWorkerEdge)) return;
        QuorumMasterWorkerEdge peer = (QuorumMasterWorkerEdge) encounteredNode;

        if (this.isMaster && peer.isMaster) {
            master.gossipWith(peer.master);
            return;
        }
        if (this.isMaster && !peer.isMaster) {
            master.ingestWorker(peer);
            master.assignToWorker(peer, contactDuration, currentTime);
            return;
        }
        // Worker side of a master contact is a no-op; the master drives it.
    }

    public boolean isMaster() { return isMaster; }
}
