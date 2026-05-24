package org.myorg.data;

public class SensorRecord {
    public String key;
    public long value;
    public long timestamp;

    public SensorRecord(String key, long value, long timestamp) {
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
    }

    public SensorRecord() {
    }
}
