package io.github.facewang753.bikeshare;

/** One change to a station's state, as written by the producer. */
public class StationStatus {
  public String stationId;
  public int bikes;
  public int ebikes;
  public int docks;
  public String status;
  public boolean renting;
  public boolean returning;

  /** When the station reported this state, in epoch seconds. This is the event time. */
  public long lastReported;

  public StationStatus() {}

  public long eventTimeMillis() {
    return lastReported * 1000;
  }
}
