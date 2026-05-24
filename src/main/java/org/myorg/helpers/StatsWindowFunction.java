package org.myorg.helpers;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.myorg.data.SensorRecord;

public class StatsWindowFunction extends ProcessWindowFunction<SensorRecord, String, String, TimeWindow> {

    @Override
    public void process(String key, Context ctx, Iterable<SensorRecord> elements, Collector<String> out) {
        long count = 0L;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        long sum = 0L;

        for (SensorRecord r : elements) {
            long v = r.value;
            count++;
            sum += v;
            if (v < min) min = v;
            if (v > max) max = v;
        }

        if (count == 0) {
            return;
        }

        double avg = (double) sum / (double) count;
        long windowStart = ctx.window().getStart();
        long windowEnd = ctx.window().getEnd();

        String json = String.format("{\"key\":\"%s\",\"window_start\":%d,\"window_end\":%d,\"min_value\":%d,\"count\":%d,\"average\":%.2f,\"max_value\":%d}", key, windowStart, windowEnd, min, count, avg, max);

        out.collect(json);
    }
}
