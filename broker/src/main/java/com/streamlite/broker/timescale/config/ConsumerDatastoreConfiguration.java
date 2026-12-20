package com.streamlite.broker.timescale.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * A separate database client for consumption: the reads of partition tables that serve gRPC
 * {@code listen} and the console's live consumer.
 *
 * It has its own connection pool, so a burst of consumers polling cannot use up the connections
 * that ingestion, topic management and the console need, and the other way round. Its connections
 * are read-only: consumption only selects messages. Committed offsets are not written here; they
 * go through JPA on the main pool.
 *
 * Settings come from {@code consumer.datasource.*}, each defaulting to the matching
 * {@code main.datasource.*} value, so it can later point at a read replica without code changes.
 */
@Configuration
public class ConsumerDatastoreConfiguration {

    @Value("${consumer.datasource.host}")
    private String host;
    @Value("${consumer.datasource.port}")
    private String port;
    @Value("${consumer.datasource.database}")
    private String database;
    @Value("${consumer.datasource.username}")
    private String username;
    @Value("${consumer.datasource.password}")
    private String password;
    @Value("${main.datasource.driver-class-name}")
    private String driver;
    @Value("${consumer.datasource.maximum-pool-size:10}")
    private int maximumPoolSize;
    @Value("${consumer.datasource.query-timeout-seconds:10}")
    private int queryTimeoutSeconds;

    /** Read-only Hikari pool named {@code consumer-pool}. */
    @Bean("consumerDataSource")
    public DataSource consumerDataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + host + ":" + port + "/" + database);
        config.setUsername(username);
        config.setPassword(password);
        config.setDriverClassName(driver);
        config.setPoolName("consumer-pool");
        config.addDataSourceProperty("ApplicationName", "streamgres-consumer");
        config.setReadOnly(true);
        config.setMaximumPoolSize(maximumPoolSize);
        config.setMinimumIdle(Math.min(2, maximumPoolSize));
        config.setIdleTimeout(30000);
        config.setConnectionTimeout(30000);
        return new HikariDataSource(config);
    }

    /**
     * {@link JdbcTemplate} on {@code consumerDataSource}. A poll that takes longer than the query
     * timeout is cancelled rather than holding a connection.
     */
    @Bean("consumerTemplate")
    public JdbcTemplate consumerTemplate(@Qualifier("consumerDataSource") DataSource dataSource) {
        JdbcTemplate template = new JdbcTemplate(dataSource);
        template.setQueryTimeout(queryTimeoutSeconds);
        return template;
    }
}
