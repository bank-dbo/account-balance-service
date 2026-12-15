package ru.arman.security;

import java.util.UUID;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

@Component
public class CurrentCustomer {
    public UUID customerId(JwtAuthenticationToken authentication) {
        String customerId = authentication.getToken().getClaimAsString("customerId");
        if (customerId == null || customerId.isBlank()) {
            throw new AccessDeniedException("JWT does not contain customerId claim");
        }
        try {
            return UUID.fromString(customerId);
        } catch (IllegalArgumentException exception) {
            throw new AccessDeniedException("JWT customerId claim is invalid");
        }
    }
}
