CREATE TABLE `prodcat_lookup` (
  `product_id` varchar(64) NOT NULL,
  `brand_name` varchar(255) DEFAULT NULL,
  `publisher` varchar(128) DEFAULT NULL,
  `affiliate_network` varchar(128) DEFAULT NULL,
  `url_type` varchar(64) DEFAULT NULL,
  `url` text,
  `tid_prefix` varchar(128) DEFAULT NULL,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `brand_id` varchar(64) DEFAULT NULL,
  PRIMARY KEY (`product_id`),
  KEY `ix_prodcat_lookup_brand_pub` (`brand_name`,`publisher`),
  KEY `ix_prodcat_lookup_network` (`affiliate_network`),
  KEY `ix_prodcat_lookup_brand_id` (`brand_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
