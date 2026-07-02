CREATE TABLE `content_page_extracts` (
  `id` int NOT NULL AUTO_INCREMENT,
  `page_id` varchar(64) NOT NULL,
  `url` text NOT NULL,
  `created_at` varchar(32) NOT NULL,
  `html_bytes` int NOT NULL DEFAULT '0',
  `screenshot_bytes` int NOT NULL DEFAULT '0',
  `data` json NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_content_page_extracts_page_id` (`page_id`)
) ENGINE=InnoDB AUTO_INCREMENT=5399 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
