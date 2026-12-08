package io.github.facewang753.bikeshare;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** JSON with snake_case field names, matching what the Python side reads and writes. */
final class Json {
  private Json() {}

  private static final Logger LOG = LoggerFactory.getLogger(Json.class);

  static final ObjectMapper MAPPER =
      new ObjectMapper()
          .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
          .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  /** A record that is not valid JSON is logged and skipped rather than failing the job. */
  static final class Reader<T> implements DeserializationSchema<T> {
    private final Class<T> type;

    Reader(Class<T> type) {
      this.type = type;
    }

    @Override
    public T deserialize(byte[] message) {
      try {
        return MAPPER.readValue(message, type);
      } catch (IOException e) {
        LOG.warn("skipping unreadable record: {}", new String(message, StandardCharsets.UTF_8));
        return null;
      }
    }

    @Override
    public boolean isEndOfStream(T next) {
      return false;
    }

    @Override
    public TypeInformation<T> getProducedType() {
      return TypeInformation.of(type);
    }
  }
}
