package com.satya.taskqueue.scheduler.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;
import java.util.Set;

/**
 * Servlet filter that enforces X-API-Key authentication on all {@code /api/**} endpoints.
 *
 * <h3>Design notes</h3>
 * <ul>
 *   <li>This class is NOT annotated with {@code @Component}. Spring Boot would
 *       auto-register any {@code @Component} filter for all URL patterns; instead,
 *       it is registered with a specific URL pattern ({@code /api/*}) via
 *       {@link com.satya.taskqueue.scheduler.config.AppConfig#apiKeyFilterRegistration}.</li>
 *   <li>Actuator endpoints ({@code /actuator/**}) are excluded automatically
 *       because the filter's URL pattern is {@code /api/*}.</li>
 *   <li>JWT can replace this filter in the future: swap the implementation in
 *       {@code AppConfig} and change the secret store — no controller changes needed.</li>
 * </ul>
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    private static final String API_KEY_HEADER = "X-API-Key";

    /** Immutable set built from the configured list; O(1) lookups. */
    private final Set<String> validKeys;

    public ApiKeyAuthFilter(List<String> validKeys) {
        this.validKeys = Set.copyOf(validKeys);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain)
            throws ServletException, IOException {

        String key = request.getHeader(API_KEY_HEADER);

        if (key != null && validKeys.contains(key)) {
            chain.doFilter(request, response);
            return;
        }

        // Reject with RFC 7807-compatible JSON body for consistency
        response.setStatus(HttpStatus.UNAUTHORIZED.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("""
                {"type":"about:blank","title":"Unauthorized",\
                "status":401,"detail":"Missing or invalid X-API-Key header"}""");
    }
}
