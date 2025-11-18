-- Create page_views table for tracking page view activity
-- This table stores information about who viewed which pages and when

CREATE TABLE IF NOT EXISTS `page_views` (
  `id` INT AUTO_INCREMENT PRIMARY KEY,
  `page_id` VARCHAR(64) NOT NULL,
  `user_email` VARCHAR(255) NULL,
  `user_name` VARCHAR(255) NULL,
  `viewed_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `ip_address` VARCHAR(45) NULL COMMENT 'IPv6 can be up to 45 characters',
  `user_agent` TEXT NULL,
  INDEX `idx_page_id` (`page_id`),
  INDEX `idx_viewed_at` (`viewed_at`),
  INDEX `idx_user_email` (`user_email`),
  INDEX `idx_page_id_viewed_at` (`page_id`, `viewed_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='Tracks page views with user information for analytics';

