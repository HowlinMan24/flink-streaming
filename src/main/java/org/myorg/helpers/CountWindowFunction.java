package org.myorg.helpers;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.myorg.data.SensorRecord;

public class CountWindowFunction extends ProcessWindowFunction<SensorRecord, String, String, TimeWindow> {

    @Override
    public void process(String key, Context ctx, Iterable<SensorRecord> elements, Collector<String> out) {
        long count = 0L;
        for (SensorRecord ignored : elements) {
            count++;
        }

        long windowStart = ctx.window().getStart();
        long windowEnd = ctx.window().getEnd();

        String json = String.format("{\"key\":\"%s\",\"window_start\":%d,\"window_end\":%d,\"count\":%d}", key, windowStart, windowEnd, count);

        out.collect(json);
    }
}
