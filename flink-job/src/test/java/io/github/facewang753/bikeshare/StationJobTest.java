package io.github.facewang753.bikeshare;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Runs the job's operators on an embedded Flink with hand-written input.
 *
 * <p>Two watermark strategies are used. LAGGING is the production one: on a short bounded input
 * its periodic watermark does not advance before the input ends, so every timer and window fires
 * at the very end. EAGER moves the watermark with every event, so timers and windows fire in the
 * middle of the input. Results that must not depend on watermark timing are asserted under both.
 */
class StationJobTest {
  private static final Duration WINDOW = Duration.ofMinutes(5);
  private static final Duration STOCKOUT = Duration.ofMinutes(10);
  private static final long MINUTE = 60_000;

  enum Watermarks {
    LAGGING,
    EAGER
  }

  private static WatermarkStrategy<StationStatus> strategy(Watermarks watermarks) {
    if (watermarks == Watermarks.LAGGING) {
      return StationJob.watermarks(Duration.ofMinutes(2));
    }
    return WatermarkStrategy.<StationStatus>forGenerator(
            context ->
                new WatermarkGenerator<StationStatus>() {
                  @Override
                  public void onEvent(StationStatus event, long timestamp, WatermarkOutput output) {
                    output.emitWatermark(new Watermark(timestamp - 1));
                  }

                  @Override
                  public void onPeriodicEmit(WatermarkOutput output) {}
                })
        .withTimestampAssigner((status, previous) -> status.eventTimeMillis());
  }

  /** A station state at {@code minute} minutes past the epoch. */
  private static StationStatus at(double minute, String station, int bikes, int docks) {
    StationStatus s = new StationStatus();
    s.stationId = station;
    s.bikes = bikes;
    s.docks = docks;
    s.status = "IN_SERVICE";
    s.renting = true;
    s.returning = true;
    s.lastReported = Math.round(minute * 60);
    return s;
  }

  private static <T> List<String> run(
      Watermarks watermarks, List<StationStatus> input, Function<StationJob.Outputs, DataStream<T>> pick)
      throws Exception {
    StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
    environment.setParallelism(1);
    DataStream<StationStatus> statuses =
        environment.fromData(input).assignTimestampsAndWatermarks(strategy(watermarks));
    StationJob.Outputs outputs = StationJob.build(statuses, WINDOW, STOCKOUT);
    List<String> results = new ArrayList<>();
    for (T result : pick.apply(outputs).executeAndCollect(100_000)) {
      results.add(result.toString());
    }
    results.sort(null);
    return results;
  }

  private static List<String> alerts(Watermarks watermarks, StationStatus... input) throws Exception {
    return run(watermarks, List.of(input), StationJob.Outputs::alerts);
  }

  private static List<String> flows(Watermarks watermarks, StationStatus... input) throws Exception {
    return run(watermarks, List.of(input), StationJob.Outputs::flows);
  }

  // ---------------------------------------------------------------------------------------------
  // Flows
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void arrivalsAndDeparturesAreSummedPerStationPerWindow(Watermarks watermarks) throws Exception {
    List<String> flows =
        flows(
            watermarks,
            at(0, "A", 10, 5), // first sighting: nothing to compare with
            at(1, "A", 8, 7), // 2 left
            at(2, "B", 3, 3),
            at(3, "A", 9, 6), // 1 arrived
            at(4, "B", 0, 6), // 3 left
            at(6, "A", 4, 11), // 5 left, next window
            at(20, "C", 1, 1)); // moves the watermark past both windows
    assertEquals(
        List.of(
            "A [0," + 5 * MINUTE + ") +1 -2",
            "A [" + 5 * MINUTE + "," + 10 * MINUTE + ") +0 -5",
            "B [0," + 5 * MINUTE + ") +0 -3"),
        flows);
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void aStateChangeThatKeepsTheBikeCountIsNotAMovement(Watermarks watermarks) throws Exception {
    assertEquals(List.of(), flows(watermarks, at(0, "A", 5, 5), at(1, "A", 5, 4), at(20, "B", 1, 1)));
  }

  @Test
  void aMovementArrivingAfterItsWindowClosedGoesToTheLateOutput() throws Exception {
    List<StationStatus> input =
        List.of(
            at(1, "C", 2, 8),
            at(20, "B", 1, 1), // watermark is now past the [5, 10) window
            at(7, "C", 1, 9)); // belongs to [5, 10)
    assertEquals(List.of("C -1 @" + 7 * MINUTE), run(Watermarks.EAGER, input, StationJob.Outputs::lateMovements));
    assertEquals(List.of(), run(Watermarks.EAGER, input, StationJob.Outputs::flows));
  }

  /** Every movement lands in exactly one window: flows add up to the change in bikes. */
  @Test
  void flowsAccountForEveryChangeInBikes() throws Exception {
    Random random = new Random(7);
    Map<String, Integer> first = new HashMap<>();
    Map<String, Integer> last = new HashMap<>();
    List<StationStatus> input = new ArrayList<>();
    double minute = 0;
    for (int i = 0; i < 2_000; i++) {
      minute += random.nextDouble() * 0.2;
      String station = "S" + random.nextInt(25);
      int bikes = Math.max(0, Math.min(20, last.getOrDefault(station, 10) + random.nextInt(7) - 3));
      first.putIfAbsent(station, bikes);
      last.put(station, bikes);
      input.add(at(minute, station, bikes, 20 - bikes));
    }

    StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
    environment.setParallelism(2);
    DataStream<StationStatus> statuses =
        // One source task, as with one Kafka partition per station key: per-station order holds.
        environment
            .fromData(input)
            .setParallelism(1)
            .assignTimestampsAndWatermarks(strategy(Watermarks.LAGGING))
            .setParallelism(1);
    Map<String, Long> net = new HashMap<>();
    for (StationFlow flow : StationJob.build(statuses, WINDOW, STOCKOUT).flows().executeAndCollect(100_000)) {
      net.merge(flow.stationId, flow.arrivals - flow.departures, Long::sum);
    }
    assertEquals(25, first.size());
    for (String station : first.keySet()) {
      assertEquals(
          (long) last.get(station) - first.get(station), net.getOrDefault(station, 0L), "station " + station);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Stockout alerts
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void aLongOutageOpensAnAlertAtTheThresholdAndResolvesOnRecovery(Watermarks watermarks) throws Exception {
    List<String> alerts =
        alerts(
            watermarks,
            at(0, "A", 3, 7),
            at(2, "A", 0, 10), // empty from minute 2
            at(13, "B", 5, 5), // under EAGER this fires A's timer; under LAGGING nothing fires yet
            at(17, "A", 2, 8)); // recovered at minute 17
    assertEquals(
        List.of(
            "A EMPTY OPEN since=" + 2 * MINUTE + " at=" + 12 * MINUTE,
            "A EMPTY RESOLVED since=" + 2 * MINUTE + " at=" + 17 * MINUTE),
        alerts);
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void aShortOutageRaisesNothing(Watermarks watermarks) throws Exception {
    assertEquals(
        List.of(), alerts(watermarks, at(0, "A", 0, 10), at(9.9, "A", 1, 9), at(30, "B", 5, 5)));
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void anOutageThatNeverEndsStaysOpen(Watermarks watermarks) throws Exception {
    assertEquals(
        List.of("A FULL OPEN since=0 at=" + 10 * MINUTE),
        alerts(watermarks, at(0, "A", 10, 0), at(30, "B", 5, 5)));
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void otherChangesDuringAnOutageDoNotRestartItsClock(Watermarks watermarks) throws Exception {
    StationStatus stillEmpty = at(6, "A", 0, 9); // a dock went out of service; still no bikes
    assertEquals(
        List.of("A EMPTY OPEN since=0 at=" + 10 * MINUTE),
        alerts(watermarks, at(0, "A", 0, 10), stillEmpty, at(30, "B", 5, 5)));
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void goingStraightFromEmptyToFullEndsOneOutageAndStartsAnother(Watermarks watermarks) throws Exception {
    List<String> alerts =
        alerts(watermarks, at(0, "A", 0, 10), at(12, "A", 10, 0), at(40, "B", 5, 5));
    assertEquals(
        List.of(
            "A EMPTY OPEN since=0 at=" + 10 * MINUTE,
            "A EMPTY RESOLVED since=0 at=" + 12 * MINUTE,
            "A FULL OPEN since=" + 12 * MINUTE + " at=" + 22 * MINUTE),
        alerts);
  }

  @ParameterizedTest
  @EnumSource(Watermarks.class)
  void aStationThatIsNotInServiceIsNotAnOutage(Watermarks watermarks) throws Exception {
    StationStatus closed = at(0, "A", 0, 10);
    closed.status = "END_OF_LIFE";
    StationStatus notRenting = at(0, "B", 0, 10);
    notRenting.renting = false;
    assertEquals(List.of(), alerts(watermarks, closed, notRenting, at(30, "C", 5, 5)));
  }

  @Test
  void eachOpenAlertHasAtMostOneResolution() throws Exception {
    Random random = new Random(11);
    List<StationStatus> input = new ArrayList<>();
    double minute = 0;
    for (int i = 0; i < 3_000; i++) {
      minute += random.nextDouble();
      int bikes = random.nextInt(4) == 0 ? 0 : random.nextInt(10);
      input.add(at(minute, "S" + random.nextInt(8), bikes, 10 - bikes));
    }
    for (Watermarks watermarks : Watermarks.values()) {
      Map<String, Integer> open = new HashMap<>();
      int resolved = 0;
      for (String alert : run(watermarks, input, StationJob.Outputs::alerts)) {
        String identity = alert.replaceAll(" (OPEN|RESOLVED) ", " ").replaceAll(" at=\\d+", "");
        if (alert.contains(" OPEN ")) {
          assertEquals(null, open.put(identity, 1), "opened twice: " + alert);
        } else {
          resolved++;
          assertTrue(open.containsKey(identity), "resolved without opening: " + alert);
        }
      }
      assertTrue(resolved > 20, watermarks + ": only " + resolved + " outages resolved");
    }
  }

  @Test
  void alertsDoNotDependOnWatermarkTiming() throws Exception {
    Random random = new Random(13);
    List<StationStatus> input = new ArrayList<>();
    double minute = 0;
    for (int i = 0; i < 3_000; i++) {
      minute += random.nextDouble();
      int bikes = random.nextInt(3) == 0 ? 0 : random.nextInt(10);
      input.add(at(minute, "S" + random.nextInt(8), bikes, 10 - bikes));
    }
    assertEquals(
        run(Watermarks.LAGGING, input, StationJob.Outputs::alerts),
        run(Watermarks.EAGER, input, StationJob.Outputs::alerts));
  }
}
