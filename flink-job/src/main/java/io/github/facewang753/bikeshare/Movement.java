package io.github.facewang753.bikeshare;

/** A change in the number of bikes at a station: positive for arrivals, negative for departures. */
public class Movement {
  public String stationId;
  public long timestamp;
  public int delta;

  public Movement() {}

  public Movement(String stationId, long timestamp, int delta) {
    this.stationId = stationId;
    this.timestamp = timestamp;
    this.delta = delta;
  }

  @Override
  public String toString() {
    return stationId + " " + (delta > 0 ? "+" : "") + delta + " @" + timestamp;
  }
}
