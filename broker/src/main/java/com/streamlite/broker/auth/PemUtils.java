package com.streamlite.broker.auth;

import org.springframework.stereotype.Component;

import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/**
 * Parses the PEM public keys that tenants register with the broker.
 */
public class PemUtils {

    /**
     * Decodes an RSA public key in X.509 SubjectPublicKeyInfo form, i.e. a PEM block with
     * {@code -----BEGIN PUBLIC KEY-----} markers (the markers are optional; all whitespace is
     * ignored). PKCS#1 keys ({@code BEGIN RSA PUBLIC KEY}) and non-RSA keys are not supported.
     *
     * @param pem the PEM text, or bare base64 of the DER-encoded key
     * @return the decoded RSA public key
     * @throws IllegalArgumentException if the body is not valid base64
     * @throws java.security.spec.InvalidKeySpecException if the bytes are not an X.509 RSA key
     */
    public static PublicKey parsePublicKey(String pem) throws Exception {
        String cleanPem = pem
                .replace("-----BEGIN PUBLIC KEY-----", "")
                .replace("-----END PUBLIC KEY-----", "")
                .replaceAll("\\s+", "");

        byte[] decoded = Base64.getDecoder().decode(cleanPem);

        X509EncodedKeySpec keySpec = new X509EncodedKeySpec(decoded);
        KeyFactory keyFactory = KeyFactory.getInstance("RSA");

        return keyFactory.generatePublic(keySpec);
    }

}
