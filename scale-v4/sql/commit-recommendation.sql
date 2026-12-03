USE taobao_rec;

DELIMITER $$
CREATE PROCEDURE IF NOT EXISTS commit_recommendation_v1(
    IN p_run VARCHAR(80), IN p_user BIGINT, IN p_partition INT, IN p_offset BIGINT,
    IN p_event_ts BIGINT, IN p_sent_ms BIGINT, IN p_started_ms BIGINT, IN p_payload LONGTEXT
)
SQL SECURITY INVOKER
MODIFIES SQL DATA
BEGIN
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;

    START TRANSACTION;
    INSERT INTO user_rec_snapshot (run_id,user_id,partition_id,offset_num,committed_ms,payload)
    VALUES (p_run,p_user,p_partition,p_offset,p_started_ms,p_payload) AS incoming
    ON DUPLICATE KEY UPDATE
        payload = IF(incoming.partition_id = user_rec_snapshot.partition_id
                     AND incoming.offset_num > user_rec_snapshot.offset_num,
                     incoming.payload, user_rec_snapshot.payload),
        committed_ms = IF(incoming.partition_id = user_rec_snapshot.partition_id
                          AND incoming.offset_num > user_rec_snapshot.offset_num,
                          incoming.committed_ms, user_rec_snapshot.committed_ms),
        offset_num = IF(incoming.partition_id = user_rec_snapshot.partition_id
                        AND incoming.offset_num > user_rec_snapshot.offset_num,
                        incoming.offset_num, user_rec_snapshot.offset_num);

    IF ROW_COUNT() > 0 THEN
        INSERT INTO rec_commits (run_id,user_id,partition_id,offset_num,event_ts,sent_ms,committed_ms)
        VALUES (p_run,p_user,p_partition,p_offset,p_event_ts,p_sent_ms,p_started_ms)
        ON DUPLICATE KEY UPDATE committed_ms = rec_commits.committed_ms;
    END IF;
    COMMIT;
END$$
DELIMITER ;

GRANT EXECUTE ON PROCEDURE taobao_rec.commit_recommendation_v1 TO 'taobao_app'@'localhost';
