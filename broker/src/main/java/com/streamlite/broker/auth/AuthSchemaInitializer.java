package com.streamlite.broker.auth;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Brings {@code app_user} up to date for authentication when the broker starts, before it takes
 * requests.
 *
 * {@code timescaledb/initdb/init.sql} only runs on an empty database, so a database created before
 * login existed gets the credential columns added here. Every statement is idempotent.
 *
 * The seeded {@code ADMIN} tenant has no password; if it still has none, it gets
 * {@code streamgres.auth.admin-password} so that someone can log in to the console. Nothing is done
 * when that property is blank.
 */
@Slf4j
@Component
public class AuthSchemaInitializer implements InitializingBean {

    private final JdbcTemplate jdbc;
    private final Credentials credentials;
    private final String adminPassword;

    public AuthSchemaInitializer(
            @Qualifier("datastoreTemplate") JdbcTemplate jdbc,
            Credentials credentials,
            @Value("${streamgres.auth.admin-password:}") String adminPassword) {
        this.jdbc = jdbc;
        this.credentials = credentials;
        this.adminPassword = adminPassword;
    }

    @Override
    public void afterPropertiesSet() {
        jdbc.execute("ALTER TABLE app_user ADD COLUMN IF NOT EXISTS password_hash TEXT");
        jdbc.execute("ALTER TABLE app_user ADD COLUMN IF NOT EXISTS client_secret_hash TEXT");
        jdbc.execute("ALTER TABLE app_user ADD COLUMN IF NOT EXISTS client_secret_created_at TIMESTAMPTZ");
        jdbc.execute("ALTER TABLE app_user ALTER COLUMN public_key_pem DROP NOT NULL");
        // gRPC consumers are resolved by secret hash (ClientSecretCache); NULLs (no secret yet) don't collide
        jdbc.execute("CREATE UNIQUE INDEX IF NOT EXISTS app_user_client_secret_hash_idx ON app_user (client_secret_hash)");

        if (!adminPassword.isBlank()) {
            int updated = jdbc.update(
                    "UPDATE app_user SET password_hash = ?, updated_at = now() WHERE tenant_id = 'ADMIN' AND password_hash IS NULL",
                    credentials.hashPassword(adminPassword));
            if (updated > 0)
                log.warn("Set the console password of tenant ADMIN from streamgres.auth.admin-password. Change it for anything but local use.");
        }
    }
}
