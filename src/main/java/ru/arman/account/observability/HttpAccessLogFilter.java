package ru.arman.account.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 3)
public class HttpAccessLogFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(HttpAccessLogFilter.class);

    private final Tracer tracer;
    private final CorrelationIdProvider correlationIdProvider;

    public HttpAccessLogFilter(
            Tracer tracer,
            CorrelationIdProvider correlationIdProvider
    ) {
        this.tracer = tracer;
        this.correlationIdProvider = correlationIdProvider;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        long startedAt = System.nanoTime();
        String errorType = "none";

        try {
            filterChain.doFilter(request, response);
        } catch (IOException | ServletException | RuntimeException exception) {
            errorType = exception.getClass().getSimpleName();
            throw exception;
        } finally {
            long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

            Object matchedPattern = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
            String route = matchedPattern instanceof String pattern ? pattern : "UNMATCHED";

            Span currentSpan = tracer.currentSpan();
            String traceId = currentSpan != null ? currentSpan.context().traceId() : "none";
            String spanId = currentSpan != null ? currentSpan.context().spanId() : "none";
            String correlationId = correlationIdProvider.getCurrentCorrelationId();

            log.info(
                    "http_server_request method={} route={} status={} duration_ms={} trace_id={} span_id={} correlation_id={} error_type={}",
                    request.getMethod(),
                    route,
                    response.getStatus(),
                    durationMs,
                    traceId,
                    spanId,
                    correlationId != null ? correlationId : "none",
                    errorType
            );
        }
    }
}
