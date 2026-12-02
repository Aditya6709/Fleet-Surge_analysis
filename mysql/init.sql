CREATE TABLE IF NOT EXISTS zones (
    zone_id VARCHAR(32) PRIMARY KEY,
    zone_name VARCHAR(100) NOT NULL,
    base_fare DECIMAL(10, 2) NOT NULL DEFAULT 50.00
);

CREATE TABLE IF NOT EXISTS zone_window_metrics (
    zone_id VARCHAR(32) NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    active_drivers INT NOT NULL,
    ride_requests INT NOT NULL,
    surge_multiplier DECIMAL(4, 2) NOT NULL,
    PRIMARY KEY (zone_id, window_start),
    CONSTRAINT fk_metrics_zone FOREIGN KEY (zone_id) REFERENCES zones(zone_id)
);

CREATE TABLE IF NOT EXISTS surge_alerts (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    zone_id VARCHAR(32) NOT NULL,
    window_start DATETIME NOT NULL,
    surge_multiplier DECIMAL(4, 2) NOT NULL,
    triggered_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_alerts_zone FOREIGN KEY (zone_id) REFERENCES zones(zone_id)
);

INSERT IGNORE INTO zones (zone_id, zone_name, base_fare) VALUES
    ('CP_DELHI', 'Connaught Place', 60.00),
    ('SAKET', 'Saket District Centre', 55.00),
    ('NOIDA_18', 'Noida Sector 18', 50.00),
    ('GURUGRAM_CYBER', 'Cyber Hub Gurugram', 70.00);