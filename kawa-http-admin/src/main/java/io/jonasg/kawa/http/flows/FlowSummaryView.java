package io.jonasg.kawa.http.flows;

import java.time.Instant;
import java.util.List;

record FlowSummaryView(
        String window,
        Instant generatedAt,
        List<String> warnings,
        List<String> topicsWithoutReader,
        List<String> topicsWithoutWriter
) {
}
