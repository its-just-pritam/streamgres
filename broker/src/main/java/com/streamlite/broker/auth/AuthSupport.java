package com.streamlite.broker.auth;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.servlet.HandlerMapping;

import java.io.IOException;
import java.util.Map;

/**
 * Helpers shared by the authentication interceptors.
 */
public final class AuthSupport {

    /**
     * Request attribute holding the tenant id the request was authenticated as. Handlers read it
     * to know who is calling; it is only set once authentication succeeded.
     */
    public static final String TENANT_ATTRIBUTE = "X-Tenant-Id";

    /** Request attribute naming how the request was authenticated: session, client-secret or signature. */
    public static final String METHOD_ATTRIBUTE = "streamgres.auth.method";

    private AuthSupport() {
    }

    /** The {@code {tenantId}} path variable of the matched handler, or {@code null} if the path has none. */
    @SuppressWarnings("unchecked")
    static String pathTenant(HttpServletRequest request) {
        Object vars = request.getAttribute(HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE);
        if (vars instanceof Map<?, ?> map) return (String) ((Map<String, String>) map).get("tenantId");
        return null;
    }

    /** Marks the request as authenticated for {@code tenantId}. */
    static void authenticate(HttpServletRequest request, String tenantId, String method) {
        request.setAttribute(TENANT_ATTRIBUTE, tenantId);
        request.setAttribute(METHOD_ATTRIBUTE, method);
    }

    /** Writes {@code {"error": message}} with the given status. */
    static void reject(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        response.setCharacterEncoding("UTF-8");
        response.getWriter().write("{\"error\":\"" + message.replace("\\", "\\\\").replace("\"", "\\\"") + "\"}");
    }
}
