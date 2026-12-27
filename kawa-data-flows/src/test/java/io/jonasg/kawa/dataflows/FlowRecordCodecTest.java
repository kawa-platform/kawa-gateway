package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecordCodec.Edge;
import io.jonasg.kawa.dataflows.FlowRecordCodec.EdgeKey;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowRecordCodecTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Instant FIRST = Instant.parse("2026-11-02T08:15:00Z");
    private static final Instant LAST = Instant.parse("2026-12-15T09:40:00Z");

    @Test
    void writesTheEdgeKeyOfAWriteWithoutOptionalFields() {
        // given
        var key = key(FlowEdgeKind.WRITES, "checkout-svc", null, null);

        // when
        var json = FlowRecordCodec.encodeKey(key);

        // then
        assertThat(json).isEqualTo(
                "{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"writes\",\"principal\":\"checkout\",\"app\":\"checkout-svc\",\"topic\":\"orders\"}");
    }

    @Test
    void writesTheGroupLastInTheKeyOfARead() {
        // given
        var key = key(FlowEdgeKind.READS, "analytics-svc", "analytics", null);

        // when
        var json = FlowRecordCodec.encodeKey(key);

        // then
        assertThat(json).isEqualTo("{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"reads\",\"principal\":\"checkout\","
                + "\"app\":\"analytics-svc\",\"topic\":\"orders\",\"group\":\"analytics\"}");
    }

    @Test
    void writesTheTargetTopicInTheKeyOfALineageEdge() {
        // given
        var key = key(FlowEdgeKind.LINEAGE, "billing", null, "invoices");

        // when
        var json = FlowRecordCodec.encodeKey(key);

        // then
        assertThat(json).isEqualTo("{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"lineage\",\"principal\":\"checkout\","
                + "\"app\":\"billing\",\"topic\":\"orders\",\"to\":\"invoices\"}");
    }

    @Test
    void leavesTheApplicationOfAnUnidentifiedClientOutOfTheKey() {
        // given
        var key = key(FlowEdgeKind.WRITES, null, null, null);

        // when
        var json = FlowRecordCodec.encodeKey(key);

        // then
        assertThat(json).isEqualTo("{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"writes\",\"principal\":\"checkout\",\"topic\":\"orders\"}");
    }

    @Test
    void readsBackAKeyWithCharactersThatNeedEscaping() {
        // given
        var key = key(FlowEdgeKind.READS, "a\"b\\c|d", "g\nh", null);

        // when
        var json = FlowRecordCodec.encodeKey(key);

        // then
        assertThat(FlowRecordCodec.key(json)).isEqualTo(key);
    }

    @Test
    void writesTheValueOfAnEdgeWithoutABasis() {
        // given
        var key = key(FlowEdgeKind.WRITES, "checkout-svc", null, null);

        // when
        var json = FlowRecordCodec.encodeEdge(key, new Edge(FIRST, LAST, "orders", List.of("checkout-svc-1"), 3));

        // then
        assertThat(JSON.readTree(json)).isEqualTo(JSON.readTree("""
                {"firstSeen":"2026-11-02T08:15:00Z","lastSeen":"2026-12-15T09:40:00Z","physical":"orders",
                 "clientIds":["checkout-svc-1"],"hosts":3,"v":1}"""));
    }

    @Test
    void writesTheTransactionBasisInTheValueOfALineageEdge() {
        // given
        var key = key(FlowEdgeKind.LINEAGE, "billing", null, "invoices");

        // when
        var json = FlowRecordCodec.encodeEdge(key, new Edge(FIRST, LAST, "orders", List.of(), 1));

        // then
        assertThat(JSON.readTree(json).get("basis").stringValue()).isEqualTo("transaction");
    }

    private static EdgeKey key(FlowEdgeKind kind, String app, String group, String to) {
        return new EdgeKey("default", kind, "checkout", app, "orders", group, to);
    }
}
