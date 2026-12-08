package io.github.facewang753.bikeshare;

/** Bikes that arrived at and left one station during one window. */
public class StationFlow {
  public String stationId;
  public long windowStart;
  public long windowEnd;
  public long arrivals;
  public long departures;

  public StationFlow() {}

  public StationFlow(String stationId, long windowStart, long windowEnd, long arrivals, long departures) {
    this.stationId = stationId;
    this.windowStart = windowStart;
    this.windowEnd = windowEnd;
    this.arrivals = arrivals;
    this.departures = departures;
  }

  @Override
  public String toString() {
    return stationId + " [" + windowStart + "," + windowEnd + ") +" + arrivals + " -" + departures;
  }
}
