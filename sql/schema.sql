CREATE DATABASE IF NOT EXISTS taobao_rec CHARACTER SET utf8mb4;
USE taobao_rec;

CREATE TABLE IF NOT EXISTS model_index (
    version VARCHAR(80) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    record_id BIGINT NOT NULL,
    document JSON NOT NULL,
    PRIMARY KEY (version, kind, record_id)
);
CREATE TABLE IF NOT EXISTS model_release (
    version VARCHAR(80) PRIMARY KEY,
    data_version VARCHAR(80) NOT NULL,
    cutoff BIGINT NOT NULL,
    penalty INT NOT NULL,
    use_low_rank BOOLEAN NOT NULL,
    ranker_file VARCHAR(255),
    row_count BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS replay_run (
    run_id VARCHAR(80) PRIMARY KEY,
    model_version VARCHAR(80) NOT NULL,
    mode ENUM('history','demo') NOT NULL,
    from_ts BIGINT NOT NULL,
    until_ts BIGINT NOT NULL,
    logical_ts BIGINT NOT NULL,
    rate INT NOT NULL,
    observed JSON NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'prepared'
);
CREATE TABLE IF NOT EXISTS user_rec_snapshot (
    run_id VARCHAR(80) NOT NULL,
    user_id BIGINT NOT NULL,
    partition_id INT NOT NULL,
    offset_num BIGINT NOT NULL,
    committed_ms BIGINT NOT NULL,
    payload JSON NOT NULL,
    PRIMARY KEY (run_id,user_id)
);

CREATE TABLE IF NOT EXISTS stream_eval_snapshot (
    run_id VARCHAR(80) NOT NULL,
    user_id BIGINT NOT NULL,
    query_ts BIGINT NOT NULL,
    partition_id INT NOT NULL,
    offset_num BIGINT NOT NULL,
    sent_ms BIGINT NOT NULL,
    committed_ms BIGINT,
    payload JSON NOT NULL,
    PRIMARY KEY (run_id,user_id,query_ts)
);
CREATE TABLE IF NOT EXISTS rec_commits (
    run_id VARCHAR(80) NOT NULL,
    user_id BIGINT NOT NULL,
    partition_id INT NOT NULL,
    offset_num BIGINT NOT NULL,
    event_ts BIGINT NOT NULL,
    sent_ms BIGINT,
    committed_ms BIGINT NOT NULL,
    PRIMARY KEY (run_id,user_id,partition_id,offset_num)
);
CREATE TABLE IF NOT EXISTS item_hot_snapshot (
    run_id VARCHAR(80) NOT NULL,
    window_end BIGINT NOT NULL,
    committed_ms BIGINT NOT NULL,
    payload JSON NOT NULL,
    PRIMARY KEY (run_id,window_end)
);
CREATE TABLE IF NOT EXISTS conversion_daily (
    data_version VARCHAR(80) NOT NULL,
    date DATE NOT NULL,
    category_id BIGINT NOT NULL,
    clicked_groups BIGINT NOT NULL,
    clicked_then_cart_groups BIGINT NOT NULL,
    clicked_then_bought_groups BIGINT NOT NULL,
    clicked_cart_bought_groups BIGINT NOT NULL,
    PRIMARY KEY (data_version,date,category_id)
);
CREATE TABLE IF NOT EXISTS rec_eval_metrics (
    experiment VARCHAR(80) NOT NULL,
    algorithm VARCHAR(24) NOT NULL,
    window_seconds INT NOT NULL,
    metrics JSON NOT NULL,
    PRIMARY KEY (experiment,algorithm,window_seconds)
);
