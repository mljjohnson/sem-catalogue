CREATE TABLE `page_ads_traffic` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `url_normalized` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `url_raw` varchar(2048) NOT NULL,
  `customer_id` varchar(20) NOT NULL,
  `date` date NOT NULL,
  `clicks` bigint NOT NULL DEFAULT '0',
  `impressions` bigint NOT NULL DEFAULT '0',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_page_ads_traffic_url_cid_date` (`url_normalized`,`customer_id`,`date`),
  KEY `ix_page_ads_traffic_url_date` (`url_normalized`,`date`),
  KEY `ix_page_ads_traffic_date` (`date`)
) ENGINE=InnoDB AUTO_INCREMENT=356467 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
