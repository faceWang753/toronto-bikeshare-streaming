package io.github.facewang753.bikeshare;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

class SinkTest {
  private static final StationFlow FLOW = new StationFlow("7001", 0, 300_000, 3, 1);

  @Test
  void recordIsKeyedByStationAndWrittenInSnakeCase() {
    ProducerRecord<byte[], byte[]> record =
        new StationJob.JsonRecords<StationFlow>("station-flows", flow -> flow.stationId)
            .serialize(FLOW, null, 299_999L);

    assertEquals("station-flows", record.topic());
    assertEquals("7001", new String(record.key(), StandardCharsets.UTF_8));
    assertEquals(299_999L, record.timestamp());
    assertEquals(
        "{\"station_id\":\"7001\",\"window_start\":0,\"window_end\":300000,\"arrivals\":3,\"departures\":1}",
        new String(record.value(), StandardCharsets.UTF_8));
  }

  @Test
  void recordWithoutAnEventTimestampLeavesItToTheBroker() {
    ProducerRecord<byte[], byte[]> record =
        new StationJob.JsonRecords<StationFlow>("station-flows", flow -> flow.stationId)
            .serialize(FLOW, null, Long.MIN_VALUE);

    assertNull(record.timestamp());
  }

  /** Attaching a sink inspects its serializer; this fails at that point if it cannot. */
  @Test
  void sinkAttachesToAStream() {
    StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();

    environment
        .fromData(FLOW)
        .sinkTo(StationJob.sink("localhost:9092", "station-flows", flow -> flow.stationId));
  }
}
