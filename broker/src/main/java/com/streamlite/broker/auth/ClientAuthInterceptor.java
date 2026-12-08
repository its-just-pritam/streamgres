package com.streamlite.broker.auth;

import com.streamlite.broker.user.exception.UserNotFoundException;
import com.streamlite.broker.user.model.TopicUser;
import com.streamlite.broker.user.repository.TopicUserRepository;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.util.Base64;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Authenticates REST requests by an RSA signature made with the tenant's private key.
 *
 * The client sends three headers: {@code X-Tenant-Id}, {@code X-Timestamp} (any string;
 * it is only signed, not checked for freshness) and {@code X-Signature}, the base64
 * SHA256withRSA signature of the canonical string
 * <pre>tenantId|timestamp|METHOD|requestURI|base64(sha256(body))</pre>
 * The request URI excludes the query string, and the body is read as text with line breaks
 * removed before hashing. The signature is verified against the tenant's
 * {@link TopicUser#getPublicKeyPem() registered public key}.
 *
 * Which paths are protected is decided in {@link WebConfig}.
 */
@Component
public class ClientAuthInterceptor implements HandlerInterceptor {

    private final TopicUserRepository topicUserRepository;

    public ClientAuthInterceptor(
            @Autowired
            TopicUserRepository topicUserRepository) {
        this.topicUserRepository = topicUserRepository;
    }

    /**
     * Lets the request through only if its signature verifies.
     *
     * Responds 401 when any of the three headers is missing or the signature does not match.
     * An unknown tenant raises {@link UserNotFoundException} instead of a 401. A malformed
     * signature (not base64) or stored key also surfaces as an exception, not a 401. Nothing
     * is stored on the request for the handler, and the body reader is consumed, so a handler
     * cannot read the body again.
     *
     * @return {@code true} to continue to the handler, {@code false} once an error was sent
     * @throws UserNotFoundException if no user has the given tenant id
     */
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {

        String tenantId = request.getHeader("X-Tenant-Id");
        String timestamp = request.getHeader("X-Timestamp");
        String signature = request.getHeader("X-Signature");

        if (tenantId == null || timestamp == null || signature == null) {
            response.sendError(401, "Missing authentication headers");
            return false;
        }

        Optional<TopicUser> topicUser = topicUserRepository.findByTenantId(tenantId);
        if(topicUser.isEmpty())
            throw new UserNotFoundException("User " + tenantId + " not found!");

        PublicKey publicKey = PemUtils.parsePublicKey(topicUser.get().getPublicKeyPem());

        String canonical = buildCanonicalString(request, timestamp, tenantId);

        if (!verifySignature(publicKey, canonical, signature)) {
            response.sendError(401, "Invalid signature");
            return false;
        }

        return true;
    }

    /**
     * Builds {@code clientId|timestamp|METHOD|requestURI|bodyHash}, where the body hash is the
     * base64 SHA-256 of the body's lines joined without separators, encoded in the platform
     * default charset. An empty body hashes the empty string.
     */
    private String buildCanonicalString(HttpServletRequest req, String timestamp, String clientId) throws Exception {

        String body = req.getReader().lines().collect(Collectors.joining());
        String bodyHash = Base64.getEncoder()
                .encodeToString(MessageDigest.getInstance("SHA-256").digest(body.getBytes()));

        return clientId + "|" + timestamp + "|" + req.getMethod() + "|" + req.getRequestURI() + "|" + bodyHash;
    }

    /**
     * Checks a base64 SHA256withRSA (PKCS#1 v1.5) signature over {@code data}.
     *
     * @throws IllegalArgumentException if {@code signatureBase64} is not valid base64
     */
    private boolean verifySignature(PublicKey pub, String data, String signatureBase64) throws Exception {

        Signature sig = Signature.getInstance("SHA256withRSA");
        sig.initVerify(pub);
        sig.update(data.getBytes());
        byte[] sigBytes = Base64.getDecoder().decode(signatureBase64);
        return sig.verify(sigBytes);
    }
}
