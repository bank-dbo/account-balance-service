package ru.arman.account.observability;

import io.micrometer.tracing.BaggageInScope;
import io.micrometer.tracing.Tracer;
import org.springframework.stereotype.Component;

@Component
public class CorrelationIdProvider {

    private static final String CORRELATION_ID = "correlationId";
    private final Tracer tracer;

    public CorrelationIdProvider(Tracer tracer) {
        this.tracer = tracer;
    }

    public String getCurrentCorrelationId() {
        var baggage = tracer.getBaggage(CORRELATION_ID);
        return baggage != null ? baggage.get() : null;
    }

    public BaggageInScope setCorrelationId(String correlationId) {
        return tracer.createBaggageInScope(CORRELATION_ID, correlationId);
    }
}
