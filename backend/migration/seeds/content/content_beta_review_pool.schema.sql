CREATE TABLE `content_beta_review_pool` (
  `id` int NOT NULL AUTO_INCREMENT,
  `page_type` varchar(128) NOT NULL,
  `vertical` varchar(255) NOT NULL,
  `url` text NOT NULL,
  `url_hash` varchar(64) NOT NULL,
  `page_id` varchar(64) DEFAULT NULL,
  `added_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `added_by` varchar(255) DEFAULT NULL,
  `notes` text,
  `region` varchar(8) NOT NULL DEFAULT 'us',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_review_pool_region_path_url` (`region`,`page_type`,`vertical`,`url_hash`),
  KEY `ix_review_pool_region_path` (`region`,`page_type`,`vertical`)
) ENGINE=InnoDB AUTO_INCREMENT=229 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
