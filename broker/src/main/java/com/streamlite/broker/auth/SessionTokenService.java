package com.streamlite.broker.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseCookie;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Optional;

/**
 * Issues and verifies console session tokens: HS256 JWTs whose subject is the tenant id.
 *
 * The console receives the token in an HttpOnly, SameSite=Strict cookie ({@value #COOKIE}), so
 * page scripts never see it and the browser's EventSource (live consumer) sends it too. API
 * clients may instead send it as {@code Authorization: Bearer <token>}.
 *
 * The signing key comes from {@code streamgres.auth.jwt-secret}. When it is blank a random key is
 * generated at startup, which logs everyone out whenever the broker restarts.
 */
@Slf4j
@Component
public class SessionTokenService {

    public static final String COOKIE = "sg_session";
    private static final String ISSUER = "streamgres";

    private final SecretKey key;
    private final Duration ttl;

    public SessionTokenService(
            @Value("${streamgres.auth.jwt-secret:}") String secret,
            @Value("${streamgres.auth.session-hours:12}") long sessionHours) {
        byte[] bytes = secret.getBytes(StandardCharsets.UTF_8);
        if (bytes.length < 32) {
            if (!secret.isBlank())
                log.warn("streamgres.auth.jwt-secret is shorter than 32 bytes; using a random key instead");
            else
                log.warn("streamgres.auth.jwt-secret is not set; using a random key, sessions end when the broker restarts");
            bytes = new byte[32];
            new SecureRandom().nextBytes(bytes);
        }
        this.key = Keys.hmacShaKeyFor(bytes);
        this.ttl = Duration.ofHours(sessionHours);
    }

    /** A signed token for {@code tenantId}, valid for the configured session length. */
    public String issue(String tenantId) {
        Instant now = Instant.now();
        return Jwts.builder()
                .issuer(ISSUER)
                .subject(tenantId)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plus(ttl)))
                .signWith(key)
                .compact();
    }

    /** The tenant id of a valid, unexpired token; empty for anything else. */
    public Optional<String> verify(String token) {
        if (token == null || token.isBlank()) return Optional.empty();
        try {
            Claims claims = Jwts.parser().verifyWith(key).requireIssuer(ISSUER).build()
                    .parseSignedClaims(token).getPayload();
            return Optional.ofNullable(claims.getSubject());
        } catch (JwtException | IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    /** The tenant id of the request's session, from the bearer header or else the session cookie. */
    public Optional<String> tenantOf(HttpServletRequest request) {
        String header = request.getHeader("Authorization");
        if (header != null && header.regionMatches(true, 0, "Bearer ", 0, 7))
            return verify(header.substring(7).trim());
        Cookie[] cookies = request.getCookies();
        if (cookies != null)
            for (Cookie c : cookies)
                if (COOKIE.equals(c.getName())) return verify(c.getValue());
        return Optional.empty();
    }

    /** The cookie that carries {@code token}; it lasts as long as the token. */
    public ResponseCookie cookie(String token) {
        return ResponseCookie.from(COOKIE, token)
                .httpOnly(true).sameSite("Strict").path("/").maxAge(ttl).build();
    }

    /** A cookie that removes the session cookie. */
    public ResponseCookie clearedCookie() {
        return ResponseCookie.from(COOKIE, "")
                .httpOnly(true).sameSite("Strict").path("/").maxAge(0).build();
    }

    public Duration ttl() {
        return ttl;
    }
}
