package dev.hooklane.api.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Optional;
import java.util.UUID;

@Component
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String ATTR_APPLICATION_ID = "hooklane.applicationId";
    public static final String HEADER_API_KEY = "X-API-Key";

    private final ApiKeyAuthService authService;

    public ApiKeyAuthFilter(ApiKeyAuthService authService) {
        this.authService = authService;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        if (!path.startsWith("/api/v1/")) {
            return true;
        }
        return "POST".equalsIgnoreCase(request.getMethod()) && "/api/v1/applications".equals(path);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        String rawKey = extractApiKey(request);
        Optional<UUID> appId = authService.authenticate(rawKey);
        if (appId.isEmpty()) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"error\":\"unauthorized\",\"message\":\"Missing or invalid API key\"}");
            return;
        }
        request.setAttribute(ATTR_APPLICATION_ID, appId.get());
        filterChain.doFilter(request, response);
    }

    private String extractApiKey(HttpServletRequest request) {
        String headerKey = request.getHeader(HEADER_API_KEY);
        if (headerKey != null && !headerKey.isBlank()) {
            return headerKey.trim();
        }
        String auth = request.getHeader("Authorization");
        if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return auth.substring(7).trim();
        }
        return null;
    }
}
