package io.github.facewang753.bikeshare;

/**
 * A station that has had no bikes (EMPTY) or no free docks (FULL) for longer than the threshold.
 * An OPEN alert is followed by exactly one RESOLVED alert with the same station, kind and since.
 */
public class Alert {
  public static final String EMPTY = "EMPTY";
  public static final String FULL = "FULL";
  public static final String OPEN = "OPEN";
  public static final String RESOLVED = "RESOLVED";

  public String stationId;
  public String kind;
  public String state;

  /** When the station became empty or full, epoch milliseconds. */
  public long since;

  /** When the alert opened or resolved, epoch milliseconds. */
  public long at;

  public Alert() {}

  public Alert(String stationId, String kind, String state, long since, long at) {
    this.stationId = stationId;
    this.kind = kind;
    this.state = state;
    this.since = since;
    this.at = at;
  }

  @Override
  public String toString() {
    return stationId + " " + kind + " " + state + " since=" + since + " at=" + at;
  }
}
