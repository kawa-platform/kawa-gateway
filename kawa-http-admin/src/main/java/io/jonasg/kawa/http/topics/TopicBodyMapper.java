package io.jonasg.kawa.http.topics;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/// Reads the `POST /topics`, `PUT /topics/{name}` and `PATCH /topics/{name}` bodies. Unknown
/// properties are refused, so a field the API no longer has (such as `exposePhysicalTopic`) is a `400`
/// naming it instead of being silently dropped.
final class TopicBodyMapper {

    static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private TopicBodyMapper() {
    }
}
