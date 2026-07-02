CREATE TABLE `daily_tasks_control` (
  `id` int NOT NULL AUTO_INCREMENT,
  `stop_requested` tinyint(1) NOT NULL,
  `updated_at` datetime DEFAULT NULL,
  `note` text,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB AUTO_INCREMENT=2 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
