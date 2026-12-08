package io.github.facewang753.bikeshare;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Reads station state changes from Kafka and derives two streams from them in event time:
 * bike flows per station per window, and alerts for stations that stay empty or full.
 */
public final class StationJob {
  private StationJob() {}

  static final OutputTag<Movement> LATE = new OutputTag<>("late-movements") {};

  /** The streams the job produces. */
  public record Outputs(
      DataStream<StationFlow> flows, DataStream<Movement> lateMovements, DataStream<Alert> alerts) {}

  /**
   * The job without its sources and sinks, so tests can drive it with their own input.
   *
   * @param statuses station states with event timestamps and watermarks assigned
   */
  public static Outputs build(DataStream<StationStatus> statuses, Duration window, Duration stockout) {
    KeyedStream<StationStatus, String> byStation = statuses.keyBy(s -> s.stationId);

    SingleOutputStreamOperator<StationFlow> flows =
        byStation
            .process(new MovementFunction())
            .name("movements")
            .keyBy(m -> m.stationId)
            .window(TumblingEventTimeWindows.of(window))
            // A movement that arrives after its window has closed is not dropped silently.
            .sideOutputLateData(LATE)
            .aggregate(new SumMovements(), new ToStationFlow())
            .name("flows-per-window");

    DataStream<Alert> alerts = byStation.process(new StockoutFunction(stockout)).name("stockout-alerts");

    return new Outputs(flows, flows.getSideOutput(LATE), alerts);
  }

  /** Accumulator: {arrivals, departures}. */
  static final class SumMovements implements AggregateFunction<Movement, long[], long[]> {
    @Override
    public long[] createAccumulator() {
      return new long[2];
    }

    @Override
    public long[] add(Movement movement, long[] sums) {
      if (movement.delta > 0) {
        sums[0] += movement.delta;
      } else {
        sums[1] -= movement.delta;
      }
      return sums;
    }

    @Override
    public long[] getResult(long[] sums) {
      return sums;
    }

    @Override
    public long[] merge(long[] a, long[] b) {
      return new long[] {a[0] + b[0], a[1] + b[1]};
    }
  }

  static final class ToStationFlow extends ProcessWindowFunction<long[], StationFlow, String, TimeWindow> {
    @Override
    public void process(String stationId, Context context, Iterable<long[]> sums, Collector<StationFlow> out) {
      long[] s = sums.iterator().next();
      TimeWindow w = context.window();
      out.collect(new StationFlow(stationId, w.getStart(), w.getEnd(), s[0], s[1]));
    }
  }

  static WatermarkStrategy<StationStatus> watermarks(Duration outOfOrderness) {
    return WatermarkStrategy.<StationStatus>forBoundedOutOfOrderness(outOfOrderness)
        .withTimestampAssigner((status, previous) -> status.eventTimeMillis())
        // Without this, a partition that goes quiet would hold every window open.
        .withIdleness(Duration.ofMinutes(1));
  }

  interface KeyOf<T> extends Serializable {
    String key(T value);
  }

  /**
   * At-least-once delivery. Every output record is identified by its key and content (a flow by
   * station and window, an alert by station, kind, since and state), so a consumer that keeps the
   * latest record per identity is unaffected by a redelivery after a restart.
   */
  static <T> KafkaSink<T> sink(String bootstrap, String topic, KeyOf<T> key) {
    return KafkaSink.<T>builder()
        .setBootstrapServers(bootstrap)
        .setRecordSerializer(new JsonRecords<>(topic, key))
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  /**
   * Written as a class rather than with the connector's builder and lambdas: the builder inspects
   * the generic types of its key and value schemas when the sink is attached, and cannot do that
   * for a lambda over a type variable.
   */
  static final class JsonRecords<T> implements KafkaRecordSerializationSchema<T> {
    private final String topic;
    private final KeyOf<T> key;

    JsonRecords(String topic, KeyOf<T> key) {
      this.topic = topic;
      this.key = key;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T value, KafkaSinkContext context, Long timestamp) {
      try {
        return new ProducerRecord<>(
            topic,
            null,
            timestamp == null || timestamp < 0 ? null : timestamp,
            key.key(value).getBytes(StandardCharsets.UTF_8),
            Json.MAPPER.writeValueAsBytes(value));
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  private static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? fallback : value;
  }

  public static void main(String[] args) throws Exception {
    String bootstrap = env("KAFKA_BOOTSTRAP", "redpanda:9092");
    Duration window = Duration.ofMinutes(Long.parseLong(env("WINDOW_MINUTES", "5")));
    Duration stockout = Duration.ofMinutes(Long.parseLong(env("STOCKOUT_MINUTES", "10")));
    Duration outOfOrderness = Duration.ofSeconds(Long.parseLong(env("OUT_OF_ORDER_SECONDS", "120")));

    StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
    environment.enableCheckpointing(30_000);

    KafkaSource<StationStatus> source =
        KafkaSource.<StationStatus>builder()
            .setBootstrapServers(bootstrap)
            .setTopics("station-status")
            .setGroupId("bikeshare-flink")
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setValueOnlyDeserializer(new Json.Reader<>(StationStatus.class))
            .build();

    Outputs outputs =
        build(environment.fromSource(source, watermarks(outOfOrderness), "station-status"), window, stockout);

    outputs.flows().sinkTo(sink(bootstrap, "station-flows", flow -> flow.stationId)).name("station-flows");
    outputs.alerts().sinkTo(sink(bootstrap, "station-alerts", alert -> alert.stationId)).name("station-alerts");
    outputs
        .lateMovements()
        .sinkTo(sink(bootstrap, "late-movements", movement -> movement.stationId))
        .name("late-movements");

    environment.execute("bikeshare-station-job");
  }
}
