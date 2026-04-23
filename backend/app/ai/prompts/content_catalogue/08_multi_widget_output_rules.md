<!-- DISABLED: not loaded. Multi-widget (table/cta/carousel) completeness rules. -->

  - NON-EMPTY OUTPUT RULE:
      * If the page visibly contains at least one valid product widget/table/CTA/card, do NOT return cards=[].
      * Return rows for the detected widget(s) according to the rules above.
      * If hints include **carousel_rail_candidate** and/or **carousel_ui_marker** (dots/arrows) and the screenshot
        shows a **horizontal** card strip, emit **carousel_card** for that rail. Do not collapse it into `product_card` main only.
      * If hints include **comparison_table_candidate** and/or a **table_candidate** for a "Comparison" / "… Comparison"
        block, emit **table_widget** rows (including small 2–3 row matrices when the headers match the comparison pattern).
      * If hints show mkpl/table candidates (rows>=3 with row CTAs) and/or CTA builder presence,
        do NOT return only a single FPO row. Emit the corresponding table_widget/cta_builder rows as well.
      * If hints show BOTH product_component_blocks>=3 and table_component_blocks>=1,
        emit both product_card rows and table_widget rows when both widgets are visibly present.
        Do not collapse everything into table_widget-only or product_card-only output.
      * If hints show product_component_blocks>=3 and many data_ecom_product_nodes,
        do NOT return zero product_card unless the page truly has no product-card UI.
      * If hints show product_widget_summary with all_cardboxes>=3 or expert_take_sections>=3,
        you MUST emit product_card rows for those stacked product widgets in addition to table_widget rows.
      * If hints show product_widget_summary with cc_widget_wrappers>=3 or title_above_card_headings>=3,
        you MUST emit product_card rows from those stacked card widgets.
      * If hints include product_component_candidate: component_type=widget credit card 2021 with rows>=3,
        output MUST include product_card rows from those containers.
