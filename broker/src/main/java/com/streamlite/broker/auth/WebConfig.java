package com.streamlite.broker.auth;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Registers {@link ClientAuthInterceptor} with Spring MVC.
 *
 * Only paths matching {@code /user/*}{@code /test} are authenticated; every other endpoint,
 * including ingestion, topic and consumer management and the platform API, is not checked.
 * The {@code /health} and {@code /public/**} exclusions have no effect today because neither
 * falls under the included pattern.
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    private final ClientAuthInterceptor interceptor;

    public WebConfig(
            @Autowired
            ClientAuthInterceptor interceptor) {
        this.interceptor = interceptor;
    }

    /** Applies the signature check to {@code /user/*}{@code /test}, minus the excluded paths. */
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(interceptor)
                .excludePathPatterns("/health")
                .excludePathPatterns("/public/**")
                .addPathPatterns("/user/*/test");
    }

}
