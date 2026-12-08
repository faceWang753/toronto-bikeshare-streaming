package io.github.facewang753.bikeshare;

import java.time.Duration;
import java.util.Objects;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Raises an alert when a station stays empty or full for longer than a threshold, and resolves it
 * when the station recovers.
 *
 * <p>A station only says something when its state changes, so "still empty after ten minutes" is
 * the absence of an event. An event-time timer covers that: it is set when the station becomes
 * empty and fires once the watermark shows that ten minutes of event time have passed.
 *
 * <p>The timer is not the only way an alert opens. The watermark trails the newest event, so a
 * station's recovery can be processed before its timer has fired even though the outage was long
 * enough. The recovery event carries the proof (its own timestamp), so the alert is opened and
 * resolved right there. Which path opens the alert depends on timing; the alerts produced do not.
 */
public class StockoutFunction extends KeyedProcessFunction<String, StationStatus, Alert> {
  private final long thresholdMillis;

  private transient ValueState<String> kind;
  private transient ValueState<Long> since;
  private transient ValueState<Boolean> alerted;

  public StockoutFunction(Duration threshold) {
    this.thresholdMillis = threshold.toMillis();
  }

  @Override
  public void open(OpenContext context) {
    kind = getRuntimeContext().getState(new ValueStateDescriptor<>("kind", String.class));
    since = getRuntimeContext().getState(new ValueStateDescriptor<>("since", Long.class));
    alerted = getRuntimeContext().getState(new ValueStateDescriptor<>("alerted", Boolean.class));
  }

  /** EMPTY, FULL, or null when the station is neither or is not in service. */
  static String condition(StationStatus status) {
    if (!"IN_SERVICE".equals(status.status)) {
      return null;
    }
    if (status.bikes == 0 && status.renting) {
      return Alert.EMPTY;
    }
    if (status.docks == 0 && status.returning) {
      return Alert.FULL;
    }
    return null;
  }

  @Override
  public void processElement(StationStatus status, Context context, Collector<Alert> out)
      throws Exception {
    long now = context.timestamp();
    String current = condition(status);
    String previous = kind.value();
    if (Objects.equals(current, previous)) {
      return;
    }
    if (previous != null) {
      long start = since.value();
      context.timerService().deleteEventTimeTimer(start + thresholdMillis);
      boolean open = Boolean.TRUE.equals(alerted.value());
      if (!open && now - start >= thresholdMillis) {
        out.collect(new Alert(status.stationId, previous, Alert.OPEN, start, start + thresholdMillis));
        open = true;
      }
      if (open) {
        out.collect(new Alert(status.stationId, previous, Alert.RESOLVED, start, now));
      }
    }
    if (current == null) {
      kind.clear();
      since.clear();
      alerted.clear();
    } else {
      kind.update(current);
      since.update(now);
      alerted.update(false);
      context.timerService().registerEventTimeTimer(now + thresholdMillis);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Alert> out) throws Exception {
    String current = kind.value();
    if (current == null || Boolean.TRUE.equals(alerted.value())) {
      return;
    }
    long start = since.value();
    if (start + thresholdMillis == timestamp) {
      alerted.update(true);
      out.collect(new Alert(context.getCurrentKey(), current, Alert.OPEN, start, timestamp));
    }
  }
}
