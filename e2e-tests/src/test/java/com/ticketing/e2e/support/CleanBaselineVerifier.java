package com.ticketing.e2e.support;

import java.util.Map;

/**
 * Verifies that the target stack's databases contain no transactional or outbox rows
 * from earlier runs before starting the E2E suite.
 */
public final class CleanBaselineVerifier {

    private CleanBaselineVerifier() {
    }

    public static void verifyCleanBaseline(Db db, E2EConfig.BackendType backend) {
        Map<String, Long> counts = db.countBaselineTableRows();
        long totalRows = counts.values().stream().mapToLong(Long::longValue).sum();
        if (totalRows > 0) {
            StringBuilder sb = new StringBuilder();
            sb.append("Dirty stack detected before E2E suite start! Found ")
                    .append(totalRows)
                    .append(" row(s) from earlier runs across transactional/outbox tables:\n");
            for (Map.Entry<String, Long> entry : counts.entrySet()) {
                sb.append("  - ").append(entry.getKey()).append(": ").append(entry.getValue()).append('\n');
            }
            sb.append("Reset the stack before running the E2E suite: ")
                    .append(resetCommandFor(backend));
            throw new AssertionError(sb.toString());
        }
    }

    public static String resetCommandFor(E2EConfig.BackendType backend) {
        if (backend == E2EConfig.BackendType.K8S) {
            return "make k8s-down && make k8s-up && make k8s-forward";
        }
        return "make stack-reset";
    }
}
