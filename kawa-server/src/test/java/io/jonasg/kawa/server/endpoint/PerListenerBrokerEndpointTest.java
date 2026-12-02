package io.jonasg.kawa.server.endpoint;

import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.Response;
import io.jonasg.kawa.protocol.kafka.KafkaApiRegistry;
import org.apache.kafka.common.message.DescribeClusterResponseData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PerListenerBrokerEndpointTest {

    private final BrokerEndpointInterceptor interceptor = new BrokerEndpointInterceptor(Map.of(
            "internal", AdvertisedListener.of(1, "kawa.kafka.svc", 9092),
            "external", AdvertisedListener.of(1, "kafka.example.com", 443)),
            AdvertisedListener.of(1, "kawa.kafka.svc", 9092));

    @Test
    void clientOnTheExternalListenerIsGivenTheExternalAddressInMetadata() {
        // given
        var data = metadata();

        // when
        interceptor.onResponse(contextOn("external"), response(KafkaApiRegistry.METADATA, data));

        // then
        assertThat(data.brokers()).withFailMessage(() -> "Metadata brokers: " + data.brokers())
                .allSatisfy(b -> assertThat(b.host() + ":" + b.port()).isEqualTo("kafka.example.com:443"));
    }

    @Test
    void clientOnTheInternalListenerIsGivenTheInternalAddressInMetadata() {
        // given
        var data = metadata();

        // when
        interceptor.onResponse(contextOn("internal"), response(KafkaApiRegistry.METADATA, data));

        // then
        assertThat(data.brokers()).withFailMessage(() -> "Metadata brokers: " + data.brokers())
                .allSatisfy(b -> assertThat(b.host() + ":" + b.port()).isEqualTo("kawa.kafka.svc:9092"));
    }

    @Test
    void clientOnTheExternalListenerIsGivenTheExternalAddressInDescribeCluster() {
        // given
        var data = describeCluster();

        // when
        interceptor.onResponse(contextOn("external"), response(KafkaApiRegistry.DESCRIBE_CLUSTER, data));

        // then
        assertThat(data.brokers()).withFailMessage(() -> "Described brokers: " + data.brokers())
                .allSatisfy(b -> assertThat(b.host() + ":" + b.port()).isEqualTo("kafka.example.com:443"));
    }

    @Test
    void clientOnTheInternalListenerIsGivenTheInternalAddressInDescribeCluster() {
        // given
        var data = describeCluster();

        // when
        interceptor.onResponse(contextOn("internal"), response(KafkaApiRegistry.DESCRIBE_CLUSTER, data));

        // then
        assertThat(data.brokers()).withFailMessage(() -> "Described brokers: " + data.brokers())
                .allSatisfy(b -> assertThat(b.host() + ":" + b.port()).isEqualTo("kawa.kafka.svc:9092"));
    }

    @Test
    void clientOnTheExternalListenerIsGivenTheExternalAddressForTheCoordinator() {
        // given
        var data = coordinator();

        // when
        interceptor.onResponse(contextOn("external"), response(KafkaApiRegistry.FIND_COORDINATOR, data));

        // then
        assertThat(data.host() + ":" + data.port()).isEqualTo("kafka.example.com:443");
        assertThat(data.coordinators()).withFailMessage(() -> "Coordinators: " + data.coordinators())
                .allSatisfy(c -> assertThat(c.host() + ":" + c.port()).isEqualTo("kafka.example.com:443"));
    }

    @Test
    void clientOnTheInternalListenerIsGivenTheInternalAddressForTheCoordinator() {
        // given
        var data = coordinator();

        // when
        interceptor.onResponse(contextOn("internal"), response(KafkaApiRegistry.FIND_COORDINATOR, data));

        // then
        assertThat(data.host() + ":" + data.port()).isEqualTo("kawa.kafka.svc:9092");
        assertThat(data.coordinators()).withFailMessage(() -> "Coordinators: " + data.coordinators())
                .allSatisfy(c -> assertThat(c.host() + ":" + c.port()).isEqualTo("kawa.kafka.svc:9092"));
    }

    @Test
    void singleAdvertisedEndpointStillAnswersEveryClientTheSameWay() {
        // given
        var legacy = new BrokerEndpointInterceptor(Map.of(), AdvertisedListener.of(1, "gateway.example.com", 9092));
        var data = metadata();

        // when
        legacy.onResponse(new GatewayContext("test", 0L), response(KafkaApiRegistry.METADATA, data));

        // then
        assertThat(data.brokers()).withFailMessage(() -> "Metadata brokers: " + data.brokers())
                .allSatisfy(b -> assertThat(b.host() + ":" + b.port()).isEqualTo("gateway.example.com:9092"));
    }

    private static GatewayContext contextOn(String listener) {
        var context = new GatewayContext("test", 0L);
        context.listener(listener);
        return context;
    }

    private static MetadataResponseData metadata() {
        var data = new MetadataResponseData();
        data.brokers().add(new MetadataResponseData.MetadataResponseBroker()
                .setNodeId(0).setHost("broker-internal").setPort(9093));
        return data;
    }

    private static DescribeClusterResponseData describeCluster() {
        var data = new DescribeClusterResponseData();
        data.brokers().add(new DescribeClusterResponseData.DescribeClusterBroker()
                .setBrokerId(0).setHost("broker-internal").setPort(9093));
        return data;
    }

    private static FindCoordinatorResponseData coordinator() {
        var data = new FindCoordinatorResponseData().setNodeId(0).setHost("coordinator-internal").setPort(9093);
        data.coordinators().add(new FindCoordinatorResponseData.Coordinator()
                .setNodeId(0).setHost("coordinator-internal").setPort(9093));
        return data;
    }

    private static Response response(int apiKey, Object body) {
        return new Response() {
            @Override
            public int apiKey() {
                return apiKey;
            }

            @Override
            public String apiName() {
                return "test";
            }

            @Override
            public short apiVersion() {
                return 1;
            }

            @Override
            public int correlationId() {
                return 1;
            }

            @Override
            public Object body() {
                return body;
            }
        };
    }
}
