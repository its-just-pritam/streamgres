package com.streamlite.broker.timescale.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * Connection pool for the broker's single PostgreSQL/TimescaleDB database, which holds both
 * metadata (users, topics, consumer offsets) and the per-partition message hypertables.
 *
 * Connection settings come from the {@code main.datasource.*} properties (host, port,
 * database, username, password, driver-class-name). Because this declares a
 * {@link DataSource} bean, Spring Boot's auto-configured datasource backs off, so JPA
 * repositories run on this same pool.
 *
 * Both beans here are {@link Primary}: an unqualified {@link DataSource} or {@link JdbcTemplate}
 * (JPA included) gets this pool, not the consumers' read-only one in
 * {@link ConsumerDatastoreConfiguration}.
 */
@Configuration
public class DatastoreConfiguration {

    @Value("${main.datasource.host}")
    private String host;
    @Value("${main.datasource.port}")
    private String port;
    @Value("${main.datasource.database}")
    private String database;
    @Value("${main.datasource.username}")
    private String username;
    @Value("${main.datasource.password}")
    private String password;
    @Value("${main.datasource.driver-class-name}")
    private String driver;

    /**
     * Hikari pool on {@code jdbc:postgresql://host:port/database}, with at most 10 connections,
     * 2 kept idle, and 30 second idle and connection-acquisition timeouts.
     */
    @Primary
    @Bean("mainDataSource")
    public DataSource mainDataSource() {

        String url = "jdbc:postgresql://" + host + ":" + port + "/" + database;

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(username);
        config.setPassword(password);
        config.setDriverClassName(driver);
        config.setPoolName("main-pool");
        config.addDataSourceProperty("ApplicationName", "streamgres-main");

        // Optional tuning
        config.setMaximumPoolSize(10);
        config.setMinimumIdle(2);
        config.setIdleTimeout(30000);
        config.setConnectionTimeout(30000);

        return new HikariDataSource(config);
    }

    /**
     * {@link JdbcTemplate} on {@code mainDataSource}, used for raw SQL against the partition
     * tables (whose names are built at runtime, so they can't be JPA entities).
     */
    @Primary
    @Bean("datastoreTemplate")
    public JdbcTemplate datastoreTemplate(
            @Autowired
            @Qualifier("mainDataSource")
            DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

}
