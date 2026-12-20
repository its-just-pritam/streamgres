package com.streamlite.broker.auth;

import io.grpc.Context;
import io.grpc.Status;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.Callable;

/**
 * The tenant a gRPC consumer call is authenticated as, and the checks that bind calls to it.
 *
 * {@link GrpcClientAuthInterceptor} puts the tenant into the gRPC {@link Context} once per call
 * (for the streaming {@code listen} and {@code ack}, once per stream), so the checks here are
 * in-memory comparisons. The console's live consumer calls the service in-process, bypassing the
 * interceptor, and sets the signed-in tenant itself with {@link #runAs}.
 *
 * With {@code streamgres.auth.grpc-required=true} (the default) a call without a secret is rejected.
 * With {@code false} (warn mode) it carries no tenant and is allowed; the interceptor logs it. A call that does
 * carry a tenant is always held to it, in either mode.
 */
@Component
public class GrpcAuth {

    /** Tenant id of the current call; {@code null} when unauthenticated (only possible when not required). */
    public static final Context.Key<String> TENANT = Context.key("streamgres-tenant");

    private final boolean required;

    public GrpcAuth(@Value("${streamgres.auth.grpc-required:true}") boolean required) {
        this.required = required;
    }

    public boolean required() {
        return required;
    }

    /** A denied gRPC call; mapped to its status by the service's exception handler. */
    public static class Denied extends RuntimeException {
        private final Status status;

        public Denied(Status status) {
            super(status.getDescription());
            this.status = status;
        }

        public Status status() {
            return status;
        }
    }

    /**
     * Checks that the current call may act for {@code tenantId} (join, refresh, leave).
     *
     * @throws Denied {@code PERMISSION_DENIED} if the call is authenticated as another tenant, or
     *                {@code UNAUTHENTICATED} if it is not authenticated and secrets are required
     */
    public void requireTenant(String tenantId) {
        String caller = TENANT.get();
        if (caller == null) {
            if (required) throw new Denied(Status.UNAUTHENTICATED.withDescription("Missing client secret"));
            return;
        }
        if (!caller.equals(tenantId))
            throw new Denied(Status.PERMISSION_DENIED.withDescription("Client secret belongs to " + caller + ", not " + tenantId));
    }

    /**
     * Whether the current call may use a session owned by {@code ownerTenantId} (listen, ack, pulse).
     * Callers treat {@code false} like an unknown session, so other tenants' sessions are not revealed.
     */
    public boolean mayUseSession(String ownerTenantId) {
        String caller = TENANT.get();
        if (caller == null) return !required;
        return caller.equals(ownerTenantId);
    }

    /** Runs {@code task} as an in-process call authenticated as {@code tenantId}. */
    public static void runAs(String tenantId, Runnable task) {
        Context.current().withValue(TENANT, tenantId).run(task);
    }

    /** Calls {@code task} as an in-process call authenticated as {@code tenantId}. */
    public static <T> T callAs(String tenantId, Callable<T> task) {
        try {
            return Context.current().withValue(TENANT, tenantId).call(task);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
