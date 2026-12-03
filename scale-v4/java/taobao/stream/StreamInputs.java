package taobao.stream;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamUtils;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

public final class StreamInputs {
    private static final int KIND = 0, USER = 1, ITEM = 2, CATEGORY = 3, BEHAVIOR = 4, TIME = 5;
    private static final long MINUTE = 60;
    private static final TypeInformation<Row> RECOMMENDATION_EVENT = Types.ROW(
        Types.STRING, Types.LONG, Types.LONG, Types.LONG, Types.STRING, Types.LONG, Types.LONG,
        Types.INT, Types.LONG, Types.LONG, Types.LONG);
    private static final TypeInformation<Row> KEYED_RECOMMENDATION_EVENT = Types.ROW(Types.LONG, RECOMMENDATION_EVENT);
    private static final TypeInformation<Row> RECOMMENDATION_KEY = Types.ROW(Types.LONG);

    private StreamInputs() { }

    private static int behavior(String action) {
        if (action == null) {
            return -1;
        }
        return switch (action) {
            case "pv" -> 0;
            case "fav" -> 1;
            case "cart" -> 2;
            case "buy" -> 3;
            default -> -1;
        };
    }

    private static boolean nonNegative(Row row, int field) {
        Long value = row.getFieldAs(field);
        return value != null && value >= 0;
    }

    private static boolean valid(Row row) {
        if (!nonNegative(row, TIME)) {
            return false;
        }
        String kind = row.getFieldAs(KIND);
        if ("progress".equals(kind)) {
            return true;
        }
        return nonNegative(row, USER) && ("query".equals(kind) || "refresh".equals(kind)
            || ("behavior".equals(kind) && behavior(row.getFieldAs(BEHAVIOR)) >= 0
                && nonNegative(row, ITEM) && nonNegative(row, CATEGORY)));
    }

    public static DataStream<Row> validated(DataStream<Row> source) {
        return source.filter((FilterFunction<Row>) StreamInputs::valid).name("validate-kafka-events");
    }

    private static Row recommendationKey(Row row) {
        // PyFlink stores state under a single-field Row, so the JVM shuffle must hash that same key.
        return Row.of(row.getField(0));
    }

    public static KeyedStream<Row, Row> recommendations(DataStream<Row> source, String observedUsers) {
        Set<Long> observed = Arrays.stream(observedUsers.split(","))
            .filter(user -> !user.isEmpty()).map(Long::valueOf).collect(Collectors.toSet());
        DataStream<Row> routed = source.filter((FilterFunction<Row>) row -> {
            Long user = row.getFieldAs(USER);
            return user != null && !"progress".equals(row.getField(KIND)) && observed.contains(user);
        }).name("select-recommendation-users")
            .map((MapFunction<Row, Row>) input -> {
                Row result = new Row(11);
                for (int i = 0; i < 9; i++) {
                    result.setField(i, input.getField(i));
                }
                result.setField(9, System.currentTimeMillis());
                return Row.of(input.getField(USER), result);
            }).returns(KEYED_RECOMMENDATION_EVENT).name("timestamp-recommendation-ingress")
            .keyBy(StreamInputs::recommendationKey, RECOMMENDATION_KEY)
            .map((MapFunction<Row, Row>) keyed -> {
                Row event = keyed.getFieldAs(1);
                event.setField(10, System.currentTimeMillis());
                return keyed;
            }).returns(KEYED_RECOMMENDATION_EVENT).name("timestamp-after-jvm-user-routing");

        // The JVM map runs after the user shuffle and keeps its key and parallelism.
        return DataStreamUtils.reinterpretAsKeyedStream(routed, StreamInputs::recommendationKey, RECOMMENDATION_KEY);
    }

    public static DataStream<Row> itemHeat(DataStream<Row> source, long first, long last, int parallelism) {
        return source.filter((FilterFunction<Row>) row -> {
            String kind = row.getFieldAs(KIND);
            return "behavior".equals(kind) || "progress".equals(kind);
        }).name("select-heat-events").keyBy(row -> "progress".equals(row.getField(KIND))
            ? -1L : row.<Long>getFieldAs(ITEM), Types.LONG)
            .process(new ItemMinutes(first, last))
            .returns(Types.ROW(Types.LONG, Types.LONG, Types.LONG, Types.PRIMITIVE_ARRAY(Types.INT),
                Types.PRIMITIVE_ARRAY(Types.INT)))
            .name("item-minute-trends-jvm").uid("item-minute-trends-jvm").setParallelism(parallelism);
    }

    public static class Bucket {
        public int[] counts = new int[4];
        public long lastTimestamp = -1;
        public long category = -1;

        public Bucket() { }
    }

    private static class ItemMinutes extends KeyedProcessFunction<Long, Row, Row> {
        private final long first;
        private final long last;
        private transient MapState<Long, Bucket> buckets;
        private transient Counter late;

        ItemMinutes(long first, long last) {
            this.first = first;
            this.last = last;
        }

        @Override
        public void open(OpenContext context) throws Exception {
            buckets = getRuntimeContext().getMapState(new MapStateDescriptor<>("item-minute-buckets",
                Types.LONG, Types.POJO(Bucket.class)));
            late = getRuntimeContext().getMetricGroup().counter("late_item_events");
        }

        private void schedule(long end, org.apache.flink.streaming.api.TimerService timers) {
            if (end <= last) {
                timers.registerEventTimeTimer(end * 1000 - 1);
            }
        }

        @Override
        public void processElement(Row event, Context context, Collector<Row> output) throws Exception {
            long timestamp = event.getFieldAs(TIME);
            if (timestamp * 1000 <= context.timerService().currentWatermark()) {
                late.inc();
                return;
            }
            if ("progress".equals(event.getField(KIND))) {
                if (timestamp % MINUTE == 0 && timestamp >= first) {
                    schedule(timestamp, context.timerService());
                }
                return;
            }
            long minute = (timestamp / MINUTE) * MINUTE;
            Bucket bucket = buckets.get(minute);
            if (bucket == null) {
                bucket = new Bucket();
                schedule(minute + MINUTE, context.timerService());
                schedule(minute + 35 * MINUTE, context.timerService());
            }
            bucket.counts[behavior(event.getFieldAs(BEHAVIOR))]++;
            long category = event.getFieldAs(CATEGORY);
            if (timestamp > bucket.lastTimestamp || (timestamp == bucket.lastTimestamp && category < bucket.category)) {
                bucket.lastTimestamp = timestamp;
                bucket.category = category;
            }
            buckets.put(minute, bucket);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<Row> output) throws Exception {
            long end = (timestamp + 1) / 1000;
            long item = context.getCurrentKey();
            if (item == -1) {
                output.collect(Row.of(end, item, -1L, new int[4], new int[4]));
                return;
            }

            int[] recent = new int[4];
            int[] previous = new int[4];
            long category = -1;
            long latest = -1;
            int recentCount = 0;
            boolean rollover = false;
            var expired = new ArrayList<Long>(1);
            for (var entry : buckets.entries()) {
                long age = end - entry.getKey();
                if (age >= 35 * MINUTE) {
                    expired.add(entry.getKey());
                }
                if (age < MINUTE || age > 35 * MINUTE) {
                    continue;
                }
                Bucket bucket = entry.getValue();
                if (bucket.lastTimestamp > latest || (bucket.lastTimestamp == latest && bucket.category < category)) {
                    latest = bucket.lastTimestamp;
                    category = bucket.category;
                }
                boolean isRecent = age <= 5 * MINUTE;
                int[] target = isRecent ? recent : previous;
                for (int i = 0; i < target.length; i++) {
                    target[i] += bucket.counts[i];
                    if (isRecent) {
                        recentCount += bucket.counts[i];
                    }
                }
                rollover |= age < 5 * MINUTE;
            }
            for (Long minute : expired) {
                buckets.remove(minute);
            }
            if (rollover) {
                schedule(end + MINUTE, context.timerService());
            }
            if (end >= first && recentCount >= 5) {
                output.collect(Row.of(end, item, category, recent, previous));
            }
        }
    }
}
