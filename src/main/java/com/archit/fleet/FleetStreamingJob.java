package com.archit.fleet;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public final class FleetStreamingJob {
    private static final ObjectMapper JSON = new ObjectMapper();

    public record Event(String eventId, String vehicleId, long eventTimeMs, double speedMph, double engineTempF) {}
    public record Metric(String vehicleId, long windowStartMs, long windowEndMs, long eventCount, double averageSpeedMph, double maximumEngineTempF) {}

    public static Event parse(String json) throws Exception {
        JsonNode node = JSON.readTree(json);
        String eventId = node.required("event_id").asText();
        String vehicleId = node.required("vehicle_id").asText();
        if (eventId.isBlank() || vehicleId.isBlank()) throw new IllegalArgumentException("ids must not be blank");
        return new Event(eventId, vehicleId, node.required("event_time_ms").asLong(), node.required("speed_mph").asDouble(), node.required("engine_temp_f").asDouble());
    }

    public static final class Deduplicate extends KeyedProcessFunction<String, Event, Event> {
        private transient ValueState<Boolean> seen;
        @Override public void open(OpenContext context) { seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen-event", Boolean.class)); }
        @Override public void processElement(Event event, Context context, Collector<Event> out) throws Exception {
            if (seen.value() == null) { seen.update(true); out.collect(event); }
        }
    }

    public static final class Accumulator { public long count; public double speedSum; public double maxTemp = Double.NEGATIVE_INFINITY; }
    public static final class Aggregate implements AggregateFunction<Event, Accumulator, Accumulator> {
        public Accumulator createAccumulator() { return new Accumulator(); }
        public Accumulator add(Event e, Accumulator a) { a.count++; a.speedSum += e.speedMph(); a.maxTemp = Math.max(a.maxTemp, e.engineTempF()); return a; }
        public Accumulator getResult(Accumulator a) { return a; }
        public Accumulator merge(Accumulator a, Accumulator b) { a.count += b.count; a.speedSum += b.speedSum; a.maxTemp = Math.max(a.maxTemp, b.maxTemp); return a; }
    }
    public static final class FinishWindow extends ProcessWindowFunction<Accumulator, Metric, String, TimeWindow> {
        @Override public void process(String key, Context context, Iterable<Accumulator> values, Collector<Metric> out) {
            Accumulator a = values.iterator().next();
            out.collect(new Metric(key, context.window().getStart(), context.window().getEnd(), a.count, a.speedSum / a.count, a.maxTemp));
        }
    }

    public static void main(String[] args) throws Exception {
        String brokers = option(args, "--brokers", "127.0.0.1:9092");
        String topic = option(args, "--topic", "fleet-telemetry");
        String output = option(args, "--output", "evidence/flink-output");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); env.enableCheckpointing(1_000L);
        KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers(brokers).setTopics(topic)
                .setGroupId("fleet-flink-evidence").setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var events = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka telemetry")
                .map(FleetStreamingJob::parse).returns(TypeInformation.of(Event.class))
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5)).withTimestampAssigner((e, ignored) -> e.eventTimeMs()));
        var metrics = events.keyBy(Event::eventId).process(new Deduplicate()).keyBy(Event::vehicleId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1))).aggregate(new Aggregate(), new FinishWindow());
        Encoder<Metric> encoder = (metric, stream) -> { stream.write(JSON.writeValueAsString(metric).getBytes(StandardCharsets.UTF_8)); stream.write('\n'); };
        metrics.sinkTo(FileSink.forRowFormat(new Path(output), encoder).build());
        env.execute("Kafka-to-Flink Fleet Telemetry");
    }

    private static String option(String[] args, String name, String fallback) {
        for (int i = 0; i < args.length - 1; i++) if (name.equals(args[i])) return args[i + 1];
        return fallback;
    }
}
