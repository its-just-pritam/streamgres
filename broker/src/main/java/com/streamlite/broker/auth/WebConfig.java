package com.streamlite.broker.auth;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Decides which endpoints need which credentials.
 *
 * <ul>
 *   <li>Open: {@code /auth/register}, {@code /auth/login}, {@code /auth/logout}, actuator
 *       ({@code /actuator/**}) and the OpenAPI docs.</li>
 *   <li>Producer credentials ({@link ClientAuthInterceptor}: client secret, signature or session):
 *       {@code /user/{tenantId}/ingest/**} and {@code /user/{tenantId}/test}.</li>
 *   <li>Console session ({@link SessionAuthInterceptor}): every other {@code /user/{tenantId}/**}
 *       endpoint (topics, partitions, messages, consumer groups, live consumer), {@code /tenants}
 *       and the signed-in {@code /auth/**} endpoints.</li>
 * </ul>
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    static final String[] PRODUCER_PATHS = {"/user/*/ingest/**", "/user/*/test"};

    private final ClientAuthInterceptor clientAuthInterceptor;
    private final SessionAuthInterceptor sessionAuthInterceptor;

    public WebConfig(ClientAuthInterceptor clientAuthInterceptor, SessionAuthInterceptor sessionAuthInterceptor) {
        this.clientAuthInterceptor = clientAuthInterceptor;
        this.sessionAuthInterceptor = sessionAuthInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(clientAuthInterceptor)
                .addPathPatterns(PRODUCER_PATHS);

        registry.addInterceptor(sessionAuthInterceptor)
                .addPathPatterns("/user/**", "/tenants", "/auth/**")
                .excludePathPatterns(PRODUCER_PATHS)
                .excludePathPatterns("/auth/register", "/auth/login", "/auth/logout");
    }
}
