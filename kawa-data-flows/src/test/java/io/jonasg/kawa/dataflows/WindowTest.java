package io.jonasg.kawa.dataflows;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class WindowTest {

    @ParameterizedTest
    @CsvSource({"15m, M15, PT15M", "1h, H1, PT1H", "24h, H24, PT24H", "7d, D7, P7D", "30d, D30, P30D"})
    void readsTheWindowTheCallerNamed(String value, Window window, Duration duration) {
        // when
        var parsed = Window.parse(value);

        // then
        assertThat(parsed).isEqualTo(window);
        assertThat(parsed.duration()).isEqualTo(duration);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "2h", "15M", "1d", " 1h", "M15"})
    void rejectsAnyOtherWindow(String value) {
        // when / then
        assertThatIllegalArgumentException().isThrownBy(() -> Window.parse(value));
    }
}
