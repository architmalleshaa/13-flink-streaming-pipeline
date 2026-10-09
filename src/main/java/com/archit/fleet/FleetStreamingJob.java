package com.archit.fleet;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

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

    /** Local evidence-only failure injector. A durable marker makes the retry fail exactly once. */
    public static final class FailureInjector extends RichMapFunction<Event, Event> {
        private final String markerPath;
        private final String attemptsPath;
        private final int failAfter;
        private final long pauseMs;
        private transient int seen;

        FailureInjector(String markerPath, String attemptsPath, int failAfter, long pauseMs) {
            this.markerPath = markerPath;
            this.attemptsPath = attemptsPath;
            this.failAfter = failAfter;
            this.pauseMs = pauseMs;
        }

        @Override public void open(OpenContext context) throws Exception {
            var path = java.nio.file.Path.of(attemptsPath);
            if (path.getParent() != null) Files.createDirectories(path.getParent());
            Files.writeString(path, "attempt=" + getRuntimeContext().getTaskInfo().getAttemptNumber() + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }

        @Override public Event map(Event event) throws Exception {
            seen++;
            if (pauseMs > 0) Thread.sleep(pauseMs);
            var marker = java.nio.file.Path.of(markerPath);
            if (failAfter > 0 && seen >= failAfter && Files.notExists(marker)) {
                if (marker.getParent() != null) Files.createDirectories(marker.getParent());
                Files.writeString(marker, "intentional failure after " + seen + " events\n", StandardOpenOption.CREATE_NEW);
                throw new RuntimeException("intentional checkpoint-recovery evidence failure");
            }
            return event;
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
        String lateOutput = option(args, "--late-output", "evidence/flink-late-output");
        String checkpointDir = option(args, "--checkpoint-dir", "evidence/checkpoints");
        String failureMarker = option(args, "--failure-marker", "");
        String attemptsPath = option(args, "--attempts-path", "evidence/restart-attempts.log");
        int failAfter = Integer.parseInt(option(args, "--fail-after", "0"));
        long pauseMs = Long.parseLong(option(args, "--pause-ms", "0"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Configuration configuration = new Configuration();
        configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        configuration.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file://" + java.nio.file.Path.of(checkpointDir).toAbsolutePath());
        if (!failureMarker.isBlank()) {
            configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
            configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
            configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(1));
        }
        env.configure(configuration);
        env.setParallelism(1); env.enableCheckpointing(1_000L);
        KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers(brokers).setTopics(topic)
                .setGroupId("fleet-flink-evidence").setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var events = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka telemetry")
                .map(FleetStreamingJob::parse).returns(TypeInformation.of(Event.class))
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5)).withTimestampAssigner((e, ignored) -> e.eventTimeMs()));
        if (!failureMarker.isBlank()) events = events.map(new FailureInjector(failureMarker, attemptsPath, failAfter, pauseMs)).returns(TypeInformation.of(Event.class));
        OutputTag<Event> lateTag = new OutputTag<>("late-events", TypeInformation.of(Event.class));
        SingleOutputStreamOperator<Metric> metrics = events.keyBy(Event::eventId).process(new Deduplicate()).keyBy(Event::vehicleId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1))).allowedLateness(Duration.ZERO)
                .sideOutputLateData(lateTag).aggregate(new Aggregate(), new FinishWindow());
        Encoder<Metric> encoder = (metric, stream) -> { stream.write(JSON.writeValueAsString(metric).getBytes(StandardCharsets.UTF_8)); stream.write('\n'); };
        Encoder<Event> eventEncoder = (event, stream) -> { stream.write(JSON.writeValueAsString(event).getBytes(StandardCharsets.UTF_8)); stream.write('\n'); };
        metrics.sinkTo(FileSink.forRowFormat(new Path(output), encoder).build());
        metrics.getSideOutput(lateTag).sinkTo(FileSink.forRowFormat(new Path(lateOutput), eventEncoder).build());
        env.execute("Kafka-to-Flink Fleet Telemetry");
    }

    private static String option(String[] args, String name, String fallback) {
        for (int i = 0; i < args.length - 1; i++) if (name.equals(args[i])) return args[i + 1];
        return fallback;
    }
}
