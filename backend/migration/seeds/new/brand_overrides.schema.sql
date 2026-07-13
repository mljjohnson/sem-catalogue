CREATE TABLE `brand_overrides` (
  `id` int NOT NULL AUTO_INCREMENT,
  `norm_key` varchar(512) NOT NULL,
  `raw_input` text,
  `clean_brand` varchar(255) DEFAULT NULL,
  `is_not_a_brand` tinyint(1) NOT NULL,
  `source` varchar(32) DEFAULT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `ix_brand_overrides_norm_key` (`norm_key`)
) ENGINE=InnoDB AUTO_INCREMENT=21470 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
