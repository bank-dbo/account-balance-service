package ru.arman.account.observability;

import io.micrometer.tracing.BaggageInScope;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 2)
public class CorrelationIdFilter extends OncePerRequestFilter {

    private static final String HEADER_NAME = "X-Correlation-Id";
    private static final Pattern VALID_CORRELATION_ID = Pattern.compile("[a-zA-Z0-9._-]{1,100}");

    private final CorrelationIdProvider correlationIdProvider;

    public CorrelationIdFilter(CorrelationIdProvider correlationIdProvider) {
        this.correlationIdProvider = correlationIdProvider;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String correlationId = resolveCorrelationId(request);
        response.setHeader(HEADER_NAME, correlationId);

        try (BaggageInScope ignored = correlationIdProvider.setCorrelationId(correlationId)) {
            filterChain.doFilter(request, response);
        }
    }

    private String resolveCorrelationId(HttpServletRequest request) {
        String correlationId = request.getHeader(HEADER_NAME);
        if (isValid(correlationId)) {
            return correlationId;
        }

        String currentId = correlationIdProvider.getCurrentCorrelationId();
        if (isValid(currentId)) {
            return currentId;
        }

        return UUID.randomUUID().toString();
    }

    private boolean isValid(String correlationId) {
        return correlationId != null && VALID_CORRELATION_ID.matcher(correlationId).matches();
    }
}
