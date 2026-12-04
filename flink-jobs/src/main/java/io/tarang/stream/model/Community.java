package io.tarang.stream.model;

/** Records of the public-charger community pipeline (real stations, real drivers' check-ins). */
public final class Community {
    private Community() {}

    /** A driver's report, as the API accepted it. {@code tsMs} is the API's clock. */
    public static class Checkin {
        public String checkinId;
        public String stationId;
        public String status;      // working, waiting, busy, broken
        public int waitMin;
        public String connector;
        public String comment;
        public String client;      // salted hash of the client
        public long tsMs;
        public double lat;         // the station's location (from the API's station cache)
        public double lon;
        public String source;      // web, bench

        public Checkin() {}
    }

    /** Health of one station after a check-in. Keyed and compacted by station. */
    public static class StationStatus {
        public String stationId;
        public String state;             // ok, busy, suspect, down
        public String lastStatus;
        public long lastMs;
        public int lastWaitMin;
        public int reliability;          // 0..100
        public double evidence;          // decayed working + broken reports
        public double expectedWaitMin;   // decayed EWMA of waits, at lastMs
        public long downSinceMs;         // 0 when not down
        public int checkins;
        public int distinctReporters;
        public long version;             // per-station emission counter: replays produce the same versions
        public long checkinTsMs;         // the check-in that produced this row (for end-to-end latency)
        public long emittedMs;

        public StationStatus() {}
    }

    /** A station went down (two or more drivers independently report it broken) or came back. */
    public static class CommunityAlert {
        public String alertId;
        public String type;              // PUBLIC_CHARGER_DOWN, PUBLIC_CHARGER_RECOVERED
        public String stationId;
        public long startMs;
        public long detectedMs;
        public double value;             // reporters (down) or minutes down (recovered)
        public String detail;
        public double lat;
        public double lon;

        public CommunityAlert() {}
    }

    /** A check-in the trust filter refused, kept for audit. */
    public static class RejectedCheckin {
        public String checkinId;
        public String stationId;
        public String client;
        public long tsMs;
        public String reason;            // impossible_travel, burst
        public String detail;

        public RejectedCheckin() {}
    }
}
