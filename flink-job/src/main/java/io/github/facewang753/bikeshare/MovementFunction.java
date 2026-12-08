package io.github.facewang753.bikeshare;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Turns successive states of a station into movements: the difference in bikes available between
 * one state and the next. The first state seen for a station has nothing to compare with and
 * produces nothing.
 */
public class MovementFunction extends KeyedProcessFunction<String, StationStatus, Movement> {
  private transient ValueState<Integer> previousBikes;

  @Override
  public void open(OpenContext context) {
    previousBikes = getRuntimeContext().getState(new ValueStateDescriptor<>("previous-bikes", Integer.class));
  }

  @Override
  public void processElement(StationStatus status, Context context, Collector<Movement> out)
      throws Exception {
    Integer previous = previousBikes.value();
    if (previous != null && previous != status.bikes) {
      out.collect(new Movement(status.stationId, context.timestamp(), status.bikes - previous));
    }
    previousBikes.update(status.bikes);
  }
}
