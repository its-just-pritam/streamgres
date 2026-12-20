package com.streamlite.broker.user.repository;

import com.streamlite.broker.topic.model.TopicMetadata;
import com.streamlite.broker.user.model.User;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

/**
 * Access to registered users (tenants) in {@code app_user}.
 */
@Repository
public interface UserRepository extends JpaRepository<User, UUID> {

    @Override
    Optional<User> findById(UUID uuid);

    /** Resolves the external tenant id used in URLs and headers to the user record. */
    @Query("select t from User t where t.tenantId = :tenantId")
    Optional<User> findByTenantId(@Param("tenantId") String tenantId);

    /** The tenant whose current client secret has this SHA-256 (hex) hash. Backed by a unique index. */
    @Query("select t.tenantId from User t where t.clientSecretHash = :hash")
    Optional<String> findTenantIdByClientSecretHash(@Param("hash") String hash);
}
