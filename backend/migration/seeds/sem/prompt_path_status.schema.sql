CREATE TABLE `prompt_path_status` (
  `id` int NOT NULL AUTO_INCREMENT,
  `page_type` varchar(64) NOT NULL,
  `vertical` varchar(128) NOT NULL,
  `status` varchar(32) NOT NULL DEFAULT 'untested',
  `notes` text,
  `last_tested_at` datetime DEFAULT NULL,
  `last_tested_by` varchar(255) DEFAULT NULL,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_prompt_path_status_path` (`page_type`,`vertical`)
) ENGINE=InnoDB AUTO_INCREMENT=2 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
