package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowRecordsTest {

    @Test
    void buildsTheEdgeRecordOfTheDesign() {
        // when
        var key = FlowRecords.edgeKey(EdgeId.reads("analytics", "analytics-svc", "eu.orders", "analytics"));
        var value = FlowRecords.edgeValue(Instant.parse("2026-11-02T08:15:00Z"), Instant.parse("2026-12-15T09:40:00Z"),
                "orders", null, List.of("analytics-svc-7d9f-1"), 3);

        // then
        assertThat(key).isEqualTo("""
                {"t":"edge","vc":"default","kind":"reads","principal":"analytics","app":"analytics-svc","topic":"eu.orders","group":"analytics"}""");
        assertThat(value).isEqualTo("""
                {"firstSeen":"2026-11-02T08:15:00Z","lastSeen":"2026-12-15T09:40:00Z","physical":"orders",\
                "clientIds":["analytics-svc-7d9f-1"],"hosts":3,"v":1}""");
    }
}
