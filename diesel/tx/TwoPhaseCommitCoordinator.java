package diesel.tx;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

/**
 * Two-phase commit coordinator (prompt4 #116/#118). Phase 1 asks every
 * participant to BEGIN, apply its writes and PREPARE; phase 2 commits all
 * prepared participants or rolls them all back. Coordinator state is persisted
 * before every transition, so {@link #recover()} can finish in-doubt work.
 */
public final class TwoPhaseCommitCoordinator {
    private static final String COMMIT_PREPARED_PREFIX = "COMMIT PREPARED '";
    private static final String ROLLBACK_PREPARED_PREFIX = "ROLLBACK PREPARED '";

    private final CoordinatorLog log;
    private final Function<String, TransactionParticipant> resolver;

    public TwoPhaseCommitCoordinator(CoordinatorLog log, Function<String, TransactionParticipant> resolver) {
        this.log = log;
        this.resolver = resolver;
    }

    public static String newGid() {
        return "TX-" + UUID.randomUUID().toString().replace("-", "");
    }

    public Object execute(String gid, List<Work> works) {
        checkGid(gid);
        if (works == null || works.isEmpty()) {
            throw new IllegalArgumentException("2PC transaction has no participants");
        }
        Map<String, List<Work>> grouped = groupWorks(works);
        log.begin(gid, new ArrayList<>(grouped.keySet()));
        List<TransactionParticipant> started = new ArrayList<>();
        List<TransactionParticipant> prepared = new ArrayList<>();
        try {
            applyPhaseOne(grouped, started, gid);
            prepareAll(gid, started, prepared);
            log.state(gid, CoordinatorState.PREPARED);
            log.state(gid, CoordinatorState.COMMITTING);
            commitAll(gid, prepared);
            log.state(gid, CoordinatorState.COMMITTED);
            return "2PC committed: " + gid;
        } catch (DistributedTransactionException | HeuristicException e) {
            throw e;
        } catch (RuntimeException e) {
            abort(gid, started, prepared);
            throw new DistributedTransactionException("2PC transaction " + gid + " aborted: " + e.getMessage(), e);
        }
    }

    private static Map<String, List<Work>> groupWorks(List<Work> works) {
        Map<String, List<Work>> grouped = new LinkedHashMap<>();
        for (Work work : works) {
            grouped.computeIfAbsent(work.participant().id(), ignored -> new ArrayList<>()).add(work);
        }
        return grouped;
    }

    private static void applyPhaseOne(Map<String, List<Work>> grouped,
                                      List<TransactionParticipant> started, String gid) {
        for (List<Work> group : grouped.values()) {
            TransactionParticipant participant = group.get(0).participant();
            run(participant, "BEGIN TRANSACTION", gid, TwoPcTimeoutManager.prepareTimeoutMs());
            started.add(participant);
            for (Work work : group) {
                run(work.participant(), work.sql(), gid, TwoPcTimeoutManager.prepareTimeoutMs());
            }
        }
    }

    private void prepareAll(String gid, List<TransactionParticipant> started,
                            List<TransactionParticipant> prepared) {
        for (TransactionParticipant participant : started) {
            ParticipantVote vote;
            try {
                vote = TwoPcTimeoutManager.withRetry(
                        () -> participant.vote("PREPARE TRANSACTION '" + gid + "'"),
                        TwoPcTimeoutManager.prepareTimeoutMs(), gid);
            } catch (RuntimeException e) {
                abort(gid, started, prepared);
                throw new DistributedTransactionException("2PC prepare failed for " + gid + ": "
                        + e.getMessage(), e);
            }
            if (!vote.isYes()) {
                abort(gid, started, prepared);
                throw new DistributedTransactionException("2PC prepare voted NO for " + gid + ": "
                        + vote.reason());
            }
            prepared.add(participant);
        }
    }

    private void commitAll(String gid, List<TransactionParticipant> prepared) {
        for (TransactionParticipant participant : prepared) {
            try {
                run(participant, COMMIT_PREPARED_PREFIX + gid + "'", gid,
                        TwoPcTimeoutManager.commitTimeoutMs());
            } catch (RuntimeException e) {
                log.heuristic(gid, HeuristicDecision.NONE);
                throw new HeuristicException(gid, "2PC commit failed for " + gid + ": " + e.getMessage()
                        + "; in-doubt, manual DBA resolution available", HeuristicDecision.NONE);
            }
        }
    }

    public void resolveHeuristically(String gid, HeuristicDecision decision) {
        if (decision == null || decision == HeuristicDecision.NONE) {
            throw new IllegalArgumentException("A heuristic decision is required for " + gid);
        }
        for (TransactionParticipant participant : participants(gid)) {
            String sql = decision == HeuristicDecision.COMMIT
                    ? COMMIT_PREPARED_PREFIX + gid + "'" : ROLLBACK_PREPARED_PREFIX + gid + "'";
            try {
                run(participant, sql, gid, TwoPcTimeoutManager.commitTimeoutMs());
            } catch (RuntimeException ignored) {
                warn(gid, participant, ignored);
            }
        }
        log.heuristic(gid, decision);
    }

    public void recover() {
        for (String gid : log.incomplete()) {
            recoverTransaction(gid);
        }
        String staleGid = staleHeuristicGid();
        if (staleGid != null) {
            throw new HeuristicException(staleGid, "2PC transaction " + staleGid
                    + " is in-doubt longer than " + TwoPcTimeoutManager.heuristicAfterMs()
                    + " ms; manual DBA resolution required", HeuristicDecision.NONE);
        }
    }

    private void recoverTransaction(String gid) {
        CoordinatorState state = log.stateOf(gid);
        List<String> ids = log.participants(gid);
        if (ids.isEmpty()) {
            return;
        }
        boolean commit = state == CoordinatorState.COMMITTING;
        String sql = commit ? COMMIT_PREPARED_PREFIX + gid + "'" : ROLLBACK_PREPARED_PREFIX + gid + "'";
        if (resolveParticipants(gid, ids, sql)) {
            log.state(gid, commit ? CoordinatorState.COMMITTED : CoordinatorState.ABORTED);
        }
    }

    private boolean resolveParticipants(String gid, List<String> ids, String sql) {
        boolean allResolved = true;
        for (String id : ids) {
            TransactionParticipant participant = resolver.apply(id);
            if (participant == null) {
                allResolved = false;
                warnUnresolved(gid, id);
                continue;
            }
            try {
                run(participant, sql, gid, TwoPcTimeoutManager.commitTimeoutMs());
            } catch (RuntimeException e) {
                allResolved = false;
                warn(gid, participant, e);
            }
        }
        return allResolved;
    }

    private String staleHeuristicGid() {
        long threshold = TwoPcTimeoutManager.heuristicAfterMs();
        long now = System.currentTimeMillis();
        for (String gid : log.heuristicGids()) {
            if (log.decisionOf(gid) != HeuristicDecision.NONE) {
                continue;
            }
            Long since = log.heuristicAt(gid);
            if (since != null && now - since >= threshold) {
                return gid;
            }
        }
        return null;
    }

    public CoordinatorLog log() {
        return log;
    }

    private void abort(String gid, List<TransactionParticipant> started, List<TransactionParticipant> prepared) {
        log.state(gid, CoordinatorState.ABORTING);
        for (TransactionParticipant participant : started) {
            String sql = prepared.contains(participant)
                    ? ROLLBACK_PREPARED_PREFIX + gid + "'" : "ROLLBACK";
            try {
                run(participant, sql, gid, TwoPcTimeoutManager.commitTimeoutMs());
            } catch (RuntimeException ignored) {
                warn(gid, participant, ignored);
            }
        }
        log.state(gid, CoordinatorState.ABORTED);
    }

    private List<TransactionParticipant> participants(String gid) {
        List<TransactionParticipant> result = new ArrayList<>();
        for (String id : log.participants(gid)) {
            TransactionParticipant participant = resolver.apply(id);
            if (participant != null) {
                result.add(participant);
            }
        }
        return result;
    }

    private static void run(TransactionParticipant participant, String sql, String gid, long timeoutMs) {
        TwoPcTimeoutManager.withRetry(() -> participant.execute(sql), timeoutMs, gid);
    }

    private static void warn(String gid, TransactionParticipant participant, RuntimeException e) {
        System.Logger logger = System.getLogger(TwoPhaseCommitCoordinator.class.getName());
        logger.log(System.Logger.Level.WARNING,
                "2PC " + gid + " cleanup failed on " + participant.id() + ": " + e.getMessage());
    }

    private static void warnUnresolved(String gid, String id) {
        System.getLogger(TwoPhaseCommitCoordinator.class.getName()).log(System.Logger.Level.WARNING,
                "2PC " + gid + " participant " + id + " is unavailable; leaving transaction in-doubt");
    }

    private static void checkGid(String gid) {
        if (gid == null || !gid.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid 2PC transaction id: " + gid);
        }
    }
}
