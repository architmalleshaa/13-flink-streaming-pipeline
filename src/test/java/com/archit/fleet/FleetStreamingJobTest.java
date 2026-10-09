package com.archit.fleet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.Test;

final class FleetStreamingJobTest {
    @Test void parsesValidTelemetry() throws Exception {
        var event = FleetStreamingJob.parse("{\"event_id\":\"e-1\",\"vehicle_id\":\"v-1\",\"event_time_ms\":1000,\"speed_mph\":55.5,\"engine_temp_f\":201.0}");
        assertEquals("e-1", event.eventId()); assertEquals(55.5, event.speedMph());
    }
    @Test void rejectsMissingRequiredFields() { assertThrows(Exception.class, () -> FleetStreamingJob.parse("{\"event_id\":\"e-1\"}")); }
}
