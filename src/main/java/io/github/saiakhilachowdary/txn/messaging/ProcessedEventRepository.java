package io.github.saiakhilachowdary.txn.messaging;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    /** Plain INSERT: a second insert of the same id fails instead of silently updating. */
    @Modifying
    @Query(value = "INSERT INTO processed_events (event_id, processed_at) VALUES (:id, now())",
            nativeQuery = true)
    void markProcessed(@Param("id") UUID eventId);
}
