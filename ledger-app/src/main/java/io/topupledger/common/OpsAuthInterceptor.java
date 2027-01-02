package io.topupledger.common;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Minimal fail-closed Bearer token authentication and anti-spoofing identity binding for all
 * non-read-only {@code /api/ops/**} endpoints (Plan 2A). Read-only {@code GET}/{@code HEAD}/{@code OPTIONS}
 * requests and {@code /console.html} remain accessible without credentials.
 */
@Component
public class OpsAuthInterceptor implements HandlerInterceptor {

    public static final String AUTHORIZATION_HEADER = "Authorization";
    public static final String BEARER_PREFIX = "Bearer ";
    public static final String OPERATOR_HEADER = "X-Operator-Id";
    public static final String ATTR_AUTHENTICATED_OPERATOR_ID = "authenticatedOperatorId";

    private static final Logger log = LoggerFactory.getLogger(OpsAuthInterceptor.class);

    private final LedgerProperties.OpsAuth config;

    public OpsAuthInterceptor(LedgerProperties properties) {
        this.config = properties.opsAuth();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String method = request.getMethod();
        if ("GET".equalsIgnoreCase(method)
                || "HEAD".equalsIgnoreCase(method)
                || "OPTIONS".equalsIgnoreCase(method)) {
            return true;
        }
        if (!config.enabled()) {
            return true;
        }

        String authHeader = request.getHeader(AUTHORIZATION_HEADER);
        if (authHeader == null || !authHeader.startsWith(BEARER_PREFIX)) {
            log.warn("Rejected ops write request: missing or non-Bearer Authorization header (method={}, path={})",
                    method, request.getRequestURI());
            throw ApiException.unauthorized("OPS_AUTH_REQUIRED",
                    "Authorization: Bearer <token> header is required");
        }
        String candidate = authHeader.substring(BEARER_PREFIX.length());
        if (candidate.isEmpty() || candidate.isBlank()) {
            log.warn("Rejected ops write request: blank Bearer token (method={}, path={})",
                    method, request.getRequestURI());
            throw ApiException.unauthorized("OPS_AUTH_REQUIRED",
                    "Authorization: Bearer <token> header is required");
        }

        byte[] candidateBytes = candidate.getBytes(StandardCharsets.UTF_8);
        String matchedOperator = null;
        for (Map.Entry<String, String> entry : config.tokens().entrySet()) {
            byte[] expectedBytes = entry.getValue().getBytes(StandardCharsets.UTF_8);
            if (MessageDigest.isEqual(expectedBytes, candidateBytes)) {
                matchedOperator = entry.getKey();
            }
        }
        if (matchedOperator == null) {
            log.warn("Rejected ops write request: invalid operator token (method={}, path={})",
                    method, request.getRequestURI());
            throw ApiException.unauthorized("OPS_AUTH_INVALID", "Invalid operator bearer token");
        }

        request.setAttribute(ATTR_AUTHENTICATED_OPERATOR_ID, matchedOperator);

        String claimedOperator = request.getHeader(OPERATOR_HEADER);
        if (claimedOperator != null && !claimedOperator.equals(matchedOperator)) {
            log.warn("Rejected ops write request: operator identity mismatch (method={}, path={}, authenticated={})",
                    method, request.getRequestURI(), matchedOperator);
            throw ApiException.forbidden("OPERATOR_IDENTITY_MISMATCH",
                    "X-Operator-Id does not match the authenticated operator");
        }
        return true;
    }

    /** Returns the server-authenticated operator ID bound to this request. */
    public static String requireOperator(HttpServletRequest request) {
        Object attr = request.getAttribute(ATTR_AUTHENTICATED_OPERATOR_ID);
        if (attr instanceof String operatorId && !operatorId.isBlank()) {
            return operatorId;
        }
        String header = request.getHeader(OPERATOR_HEADER);
        if (header == null || header.isBlank()) {
            throw ApiException.badRequest("MISSING_HEADER", "Required header missing: " + OPERATOR_HEADER);
        }
        return header;
    }

    @Configuration
    static class OpsAuthWebConfig implements WebMvcConfigurer {

        private final OpsAuthInterceptor interceptor;

        OpsAuthWebConfig(OpsAuthInterceptor interceptor) {
            this.interceptor = interceptor;
        }

        @Override
        public void addInterceptors(InterceptorRegistry registry) {
            registry.addInterceptor(interceptor).addPathPatterns("/api/ops/**");
        }
    }
}
