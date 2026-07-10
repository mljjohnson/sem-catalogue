CREATE TABLE `mention_runs` (
  `id` int NOT NULL AUTO_INCREMENT,
  `url` text NOT NULL,
  `status` varchar(32) NOT NULL,
  `source` varchar(32) DEFAULT NULL,
  `created_at` datetime DEFAULT NULL,
  `duration_ms` int DEFAULT NULL,
  `segments` json DEFAULT NULL,
  `debug` json DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB AUTO_INCREMENT=7 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
