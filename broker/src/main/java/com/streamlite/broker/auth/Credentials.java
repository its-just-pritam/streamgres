package com.streamlite.broker.auth;

import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * Hashing and checking of tenant credentials.
 *
 * People choose passwords, so they are stored as BCrypt hashes. Client secrets are 32
 * random bytes generated here and checked on every ingestion request, so a fast SHA-256 is
 * enough: guessing one is not feasible, however quickly hashes can be computed.
 */
@Component
public class Credentials {

    /** Prefix of every client secret, so a leaked one is easy to recognize and scan for. */
    public static final String SECRET_PREFIX = "sgs_";

    private final BCryptPasswordEncoder bcrypt = new BCryptPasswordEncoder();
    private final SecureRandom random = new SecureRandom();

    /**
     * A hash that no password matches, checked when the tenant does not exist so that a failed
     * login takes the same time whether or not the tenant id is registered.
     */
    private final String dummyHash = bcrypt.encode("streamgres-no-such-user");

    public String hashPassword(String password) {
        return bcrypt.encode(password);
    }

    /** Whether {@code password} matches {@code hash}; a {@code null} hash never matches. */
    public boolean passwordMatches(String password, String hash) {
        if (password == null) return false;
        if (hash == null) {
            bcrypt.matches(password, dummyHash);
            return false;
        }
        return bcrypt.matches(password, hash);
    }

    /** A new client secret: {@value #SECRET_PREFIX} followed by 32 random bytes in base64url. */
    public String newClientSecret() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return SECRET_PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** SHA-256 of the secret, hex encoded. */
    public String hashClientSecret(String secret) {
        return HexFormat.of().formatHex(sha256(secret));
    }

    /** Constant-time check of a presented secret against a stored hash; a {@code null} hash never matches. */
    public boolean clientSecretMatches(String secret, String storedHash) {
        if (secret == null || storedHash == null) return false;
        byte[] expected;
        try {
            expected = HexFormat.of().parseHex(storedHash);
        } catch (IllegalArgumentException e) {
            return false;
        }
        return MessageDigest.isEqual(sha256(secret), expected);
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
