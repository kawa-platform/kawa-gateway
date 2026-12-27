package io.jonasg.kawa.dataflows;

/// How a lineage edge is known.
public enum LineageBasis {
    /// Exact: seen in a transaction.
    TRANSACTION,
    /// Guessed: one application reads the source and writes the target.
    INFERRED
}
