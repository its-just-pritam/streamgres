package com.streamlite.broker.auth;

import com.streamlite.broker.user.model.User;
import com.streamlite.broker.user.repository.UserRepository;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.util.Base64;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Authenticates producer (machine) requests: message ingestion and the {@code /test} check.
 *
 * A request is accepted, in this order, with:
 * <ol>
 *   <li>{@code X-Client-Secret}: the tenant's client secret, generated at registration or from the
 *       console. The tenant is the one in the path.</li>
 *   <li>A signed request ({@code X-Tenant-Id}, {@code X-Timestamp}, {@code X-Signature}): a base64
 *       SHA256withRSA signature, made with the tenant's private key, of
 *       <pre>tenantId|timestamp|METHOD|requestURI|base64(sha256(body))</pre>
 *       Only accepted on requests without a body (GET), because checking it consumes the body.</li>
 *   <li>A console session, so the console's Produce page works for the logged-in tenant.</li>
 * </ol>
 * Responds 401 when none of them is present or valid, and 403 when a session belongs to another
 * tenant than the path's. On success the tenant id is stored in {@link AuthSupport#TENANT_ATTRIBUTE}.
 *
 * Which paths are protected is decided in {@link WebConfig}.
 */
@Component
public class ClientAuthInterceptor implements HandlerInterceptor {

    public static final String CLIENT_SECRET_HEADER = "X-Client-Secret";

    private final UserRepository userRepository;
    private final Credentials credentials;
    private final SessionTokenService sessions;

    public ClientAuthInterceptor(UserRepository userRepository, Credentials credentials, SessionTokenService sessions) {
        this.userRepository = userRepository;
        this.credentials = credentials;
        this.sessions = sessions;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        String pathTenant = AuthSupport.pathTenant(request);

        String secret = request.getHeader(CLIENT_SECRET_HEADER);
        if (secret != null) {
            Optional<User> user = pathTenant == null ? Optional.empty() : userRepository.findByTenantId(pathTenant);
            if (user.isEmpty() || !credentials.clientSecretMatches(secret.trim(), user.get().getClientSecretHash())) {
                AuthSupport.reject(response, 401, "Invalid client secret");
                return false;
            }
            AuthSupport.authenticate(request, pathTenant, "client-secret");
            return true;
        }

        if (request.getHeader("X-Signature") != null)
            return checkSignature(request, response, pathTenant);

        Optional<String> sessionTenant = sessions.tenantOf(request);
        if (sessionTenant.isPresent()) {
            if (!sessionTenant.get().equals(pathTenant)) {
                AuthSupport.reject(response, 403, "Signed in as " + sessionTenant.get() + ", not " + pathTenant);
                return false;
            }
            AuthSupport.authenticate(request, pathTenant, "session");
            return true;
        }

        AuthSupport.reject(response, 401, "Missing credentials: send the " + CLIENT_SECRET_HEADER + " header");
        return false;
    }

    /** Verifies a signed request for the path's tenant. */
    private boolean checkSignature(HttpServletRequest request, HttpServletResponse response, String pathTenant) throws Exception {
        String tenantId = request.getHeader("X-Tenant-Id");
        String timestamp = request.getHeader("X-Timestamp");
        String signature = request.getHeader("X-Signature");

        if (tenantId == null || timestamp == null) {
            AuthSupport.reject(response, 401, "Missing authentication headers");
            return false;
        }
        if (!tenantId.equals(pathTenant)) {
            AuthSupport.reject(response, 403, "Request is signed for " + tenantId + ", not " + pathTenant);
            return false;
        }
        if (request.getContentLengthLong() > 0 || request.getHeader("Transfer-Encoding") != null) {
            AuthSupport.reject(response, 401, "Signed requests are only accepted without a body; use " + CLIENT_SECRET_HEADER);
            return false;
        }

        Optional<User> user = userRepository.findByTenantId(tenantId);
        if (user.isEmpty() || user.get().getPublicKeyPem() == null) {
            AuthSupport.reject(response, 401, "Invalid signature");
            return false;
        }

        boolean valid;
        try {
            PublicKey publicKey = PemUtils.parsePublicKey(user.get().getPublicKeyPem());
            valid = verifySignature(publicKey, buildCanonicalString(request, timestamp, tenantId), signature);
        } catch (IllegalArgumentException | java.security.GeneralSecurityException e) {
            valid = false;
        }
        if (!valid) {
            AuthSupport.reject(response, 401, "Invalid signature");
            return false;
        }
        AuthSupport.authenticate(request, tenantId, "signature");
        return true;
    }

    /**
     * Builds {@code clientId|timestamp|METHOD|requestURI|bodyHash}, where the body hash is the
     * base64 SHA-256 of the body's lines joined without separators. An empty body hashes the
     * empty string.
     */
    private String buildCanonicalString(HttpServletRequest req, String timestamp, String clientId) throws Exception {
        String body = req.getReader().lines().collect(Collectors.joining());
        String bodyHash = Base64.getEncoder()
                .encodeToString(MessageDigest.getInstance("SHA-256").digest(body.getBytes(StandardCharsets.UTF_8)));
        return clientId + "|" + timestamp + "|" + req.getMethod() + "|" + req.getRequestURI() + "|" + bodyHash;
    }

    /** Checks a base64 SHA256withRSA (PKCS#1 v1.5) signature over {@code data}. */
    private boolean verifySignature(PublicKey pub, String data, String signatureBase64) throws Exception {
        Signature sig = Signature.getInstance("SHA256withRSA");
        sig.initVerify(pub);
        sig.update(data.getBytes(StandardCharsets.UTF_8));
        return sig.verify(Base64.getDecoder().decode(signatureBase64));
    }
}
