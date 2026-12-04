package io.tarang.stream.model;

/**
 * A row from the compacted reference topic, flattened. The simulator (in a real
 * utility: the asset registry) owns this data; Flink keeps all of it in
 * broadcast state.
 */
public class Asset {
    public String entityType;   // substation, transformer, device
    public String id;
    public String kind;         // device kind
    public String substationId;
    public String feederId;
    public String transformerId;
    public String name;
    public String city;
    public double lat;
    public double lon;
    public boolean netMetered;
    public String meterClass;
    public String siteType;
    public double maxPowerKw;
    public double ratedKw;
    public double nominalKv;
    public double kva;          // transformer rating

    public Asset() {}
}
