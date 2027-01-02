package io.jonasg.kawa.server.broker;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EndpointTest {

    @Test
    void parsesHostAndPort() {
        // given
        var address = "localhost:9092";

        // when
        var endpoint = Endpoint.parse(address);

        // then
        assertThat(endpoint)
                .withFailMessage(() -> "'" + address + "' was parsed as host '" + endpoint.host() + "', port " + endpoint.port())
                .isEqualTo(new Endpoint("localhost", 9092));
    }

    @Test
    void parsesAddressWithAScheme() {
        // given
        var address = "PLAINTEXT://localhost:9092";

        // when
        var endpoint = Endpoint.parse(address);

        // then
        assertThat(endpoint)
                .withFailMessage(() -> "'" + address + "' was parsed as host '" + endpoint.host() + "', port " + endpoint.port())
                .isEqualTo(new Endpoint("localhost", 9092));
    }

    @Test
    void parsesIpv6AddressWithoutItsBrackets() {
        // given
        var address = "[::1]:9092";

        // when
        var endpoint = Endpoint.parse(address);

        // then
        assertThat(endpoint)
                .withFailMessage(() -> "'" + address + "' was parsed as host '" + endpoint.host() + "', port " + endpoint.port())
                .isEqualTo(new Endpoint("::1", 9092));
    }

    @Test
    void writesIpv6AddressWithBrackets() {
        // given
        var endpoint = new Endpoint("::1", 9092);

        // when
        var written = endpoint.toString();

        // then
        assertThat(written)
                .withFailMessage(() -> "The IPv6 address was written as '" + written + "'")
                .isEqualTo("[::1]:9092");
    }

    @Test
    void refusesAddressWithoutAPort() {
        // given
        var address = "localhost";

        // when
        var thrown = assertThatThrownBy(() -> Endpoint.parse(address));

        // then
        thrown.withFailMessage(() -> "'" + address + "' was not refused as an invalid bootstrap server")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid bootstrap server: " + address);
    }

    @Test
    void refusesPortThatIsNotANumber() {
        // given
        var address = "localhost:kafka";

        // when
        var thrown = assertThatThrownBy(() -> Endpoint.parse(address));

        // then
        thrown.withFailMessage(() -> "'" + address + "' was not refused as an invalid bootstrap server")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid bootstrap server: " + address);
    }

    @Test
    void refusesPortAboveTheHighestPort() {
        // given
        var address = "localhost:65536";

        // when
        var thrown = assertThatThrownBy(() -> Endpoint.parse(address));

        // then
        thrown.withFailMessage(() -> "'" + address + "' was not refused as an invalid bootstrap server")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid bootstrap server: " + address);
    }

    @Test
    void refusesPortTooLargeForANumber() {
        // given
        var address = "localhost:99999999999";

        // when
        var thrown = assertThatThrownBy(() -> Endpoint.parse(address));

        // then
        thrown.withFailMessage(() -> "'" + address + "' was not refused as an invalid bootstrap server")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid bootstrap server: " + address);
    }
}
