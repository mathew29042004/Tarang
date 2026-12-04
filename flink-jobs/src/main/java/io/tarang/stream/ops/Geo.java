package io.tarang.stream.ops;

/** Great-circle distance. */
public final class Geo {
    private Geo() {}

    public static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
        double r = 6371.0, rad = Math.PI / 180;
        double dLat = (lat2 - lat1) * rad, dLon = (lon2 - lon1) * rad;
        double h = Math.pow(Math.sin(dLat / 2), 2)
                + Math.cos(lat1 * rad) * Math.cos(lat2 * rad) * Math.pow(Math.sin(dLon / 2), 2);
        return 2 * r * Math.asin(Math.sqrt(h));
    }
}
