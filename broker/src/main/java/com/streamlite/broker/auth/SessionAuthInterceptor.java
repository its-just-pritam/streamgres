package com.streamlite.broker.auth;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Optional;

/**
 * Requires a console session (see {@link SessionTokenService}) for topic, partition, consumer group
 * and console endpoints.
 *
 * Responds 401 when the request carries no valid session, and 403 when the path's
 * {@code {tenantId}} is not the logged-in tenant, so a tenant can only see and change its own
 * topics. On success the tenant id is stored in {@link AuthSupport#TENANT_ATTRIBUTE}.
 *
 * Which paths it covers is decided in {@link WebConfig}.
 */
@Component
public class SessionAuthInterceptor implements HandlerInterceptor {

    private final SessionTokenService sessions;

    public SessionAuthInterceptor(SessionTokenService sessions) {
        this.sessions = sessions;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        if (HttpMethod.OPTIONS.matches(request.getMethod())) return true;

        Optional<String> tenant = sessions.tenantOf(request);
        if (tenant.isEmpty()) {
            AuthSupport.reject(response, 401, "Log in to continue");
            return false;
        }
        String pathTenant = AuthSupport.pathTenant(request);
        if (pathTenant != null && !pathTenant.equals(tenant.get())) {
            AuthSupport.reject(response, 403, "Signed in as " + tenant.get() + ", not " + pathTenant);
            return false;
        }
        AuthSupport.authenticate(request, tenant.get(), "session");
        return true;
    }
}
