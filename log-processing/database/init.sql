-- Create logs table
CREATE TABLE IF NOT EXISTS application_logs (
    id SERIAL PRIMARY KEY,
    log_level VARCHAR(10) NOT NULL,
    message TEXT NOT NULL,
    service VARCHAR(50) NOT NULL,
    user_id VARCHAR(50),
    action VARCHAR(50),
    ip_address VARCHAR(45),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index for better query performance
CREATE INDEX IF NOT EXISTS idx_log_level ON application_logs(log_level);
CREATE INDEX IF NOT EXISTS idx_timestamp ON application_logs(timestamp);
CREATE INDEX IF NOT EXISTS idx_service ON application_logs(service);

-- Create summary table for analytics
CREATE TABLE IF NOT EXISTS log_summary (
    id SERIAL PRIMARY KEY,
    summary_date DATE NOT NULL,
    service VARCHAR(50) NOT NULL,
    total_logs INTEGER DEFAULT 0,
    error_count INTEGER DEFAULT 0,
    unique_users INTEGER DEFAULT 0
);

-- Insert initial summary record
INSERT INTO log_summary (summary_date, service, total_logs, error_count, unique_users)
VALUES (CURRENT_DATE, 'flask-app', 0, 0, 0)
ON CONFLICT DO NOTHING;