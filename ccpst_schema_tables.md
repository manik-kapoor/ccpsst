# CCPST Schema (v0.2.4) — Table Column Definitions

> **Format**: Suitable for direct paste into Confluence. Each table shows column name, data type, and mandatory flag (M=Mandatory, O=Optional).

---

## Core Tables

### ReportingHeader
| Column | Type | Mandatory |
|--------|------|-----------|
| ccp_lei | string | M |
| ccp_name | string | M |

---

## Entity & Member Tables

### CCPMemberEntities
| Column | Type | Mandatory |
|--------|------|-----------|
| entity_full_name | string | M |
| entity_lei | string | O |
| entity_code | string | M |
| ultimate_parent_full_name | string | M |
| ultimate_parent_lei | string | O |
| reference_date | date | M |

### MemberAccounts
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_service | string | M |
| clearing_member_code | string | M |
| account_group_code | string | M |
| account_id | string | M |
| client_lei | string | O |
| account_description | string | M |
| other_account_type | string | O |
| use_surplus_same_cm_same_df | string | M |
| sequence_for_coverage_of_losses | string | M |
| surplus_can_be_used_in_other_dfs_for_the_same_cm | boolean | M |
| porting | boolean | M |
| reference_date | date | M |

### ClearingMemberFinancialResources
| Column | Type | Mandatory |
|--------|------|-----------|
| entity_code | string | M |
| iso_currency | string | M |
| as_of_date | date | M |
| actual_value | double | M |
| required_amount | double | M |
| type | string | M |
| source | string | O |
| note | string | O |
| reference_date | date | M |

---

## Default Fund & Resources Tables

### PrefundedResources
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | O |
| default_waterfall_layer | string | M |
| available_at_level | string | M |
| scenario_id | string | M |
| iso_currency | string | M |
| amount | double | M |
| description | string | O |
| reference_date | date | M |

### DefaultFundContributions
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| iso_currency | string | M |
| scenario_id | string | M |
| default_fund_contribution | double | M |
| reference_date | date | M |

### PowersOfAssessment
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| poa_for_nth_default_non_cumulative | integer | M |
| iso_currency | string | M |
| poa_amount_callable | double | M |
| capped_at_stress_loss_over_member_resources | boolean | M |
| reference_date | date | M |

---

## Collateral & Margin Tables

### CollateralReceived
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | O |
| clearing_member_code | string | O |
| account_id | string | O |
| collateral_isin | string | O |
| collateral_iso_currency | string | M |
| aggregation_iso_currency | string | M |
| collateral_iso_country_code | string | O |
| collateral_type | string | M |
| collateral_type_other | string | O |
| collateral_maturity_date | date | O |
| issuer_lei | string | O |
| risk_factor_id | string | O |
| modified_duration | double | O |
| collateral_custodian_lei | string | O |
| collateral_first_usable_date | date | M |
| default_waterfall_layer | string | M |
| collateral_permitted_usage | string | M |
| collateral_pool_code | string | O |
| scenario_id | string | M |
| collateral_stressed_scenario_value | double | M |
| reference_date | date | M |

### MarginRequirements
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| margin_type | string | M |
| margin_type_detail | string | O |
| requirement_iso_currency | string | M |
| requirement_amount | double | M |
| reference_date | date | M |

---

## Account P&L Tables

### AccountPnL
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| scenario_id | string | M |
| iso_currency | string | M |
| total_scenario_pnl | double | M |
| non_stress_pnl | double | M |
| required_margin_collateral_stressed | double | M |
| total_margin_collateral_stressed | double | M |
| stress_pnl_after_stressed_required_margin | double | M |
| stress_pnl_after_stressed_total_margin | double | M |
| reference_date | date | M |

---

## Account Position Tables

### AccountPositionsEnergy
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| contract_iso_currency | string | M |
| underlying_iso_currency | string | M |
| transaction_type | string | M |
| delivery_type | string | M |
| delivery_point_eic_code | string | O |
| delivery_point_country_code | string | O |
| delivery_point_name | string | O |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsAgricultural
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| iso_currency | string | M |
| transaction_type | string | M |
| delivery_type | string | M |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsMetals
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| contract_iso_currency | string | M |
| underlying_iso_currency | string | M |
| transaction_type | string | M |
| delivery_type | string | M |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsFreight
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| contract_iso_currency | string | M |
| underlying_iso_currency | string | M |
| size | string | M |
| route_time | string | M |
| transaction_type | string | M |
| delivery_type | string | M |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsEquities
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| market_capitalisation | string | M |
| iso_currency | string | M |
| isin | string | O |
| aggregated_others | string | O |
| lei_of_issuer_if_cm | string | O |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsEquityDerivatives
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| market_capitalisation | string | O |
| iso_currency | string | M |
| isin | string | O |
| index | string | O |
| lei_of_issuer_if_cm | string | O |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsBonds
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| iso_currency | string | M |
| isin | string | O |
| lei_of_issuer_if_cm | string | O |
| maturity_date | date | M |
| maturity_bucket | string | O |
| modified_duration | double | M |
| rating_bracket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsBondDerivatives
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| iso_currency | string | M |
| underlying_type | string | M |
| underlying_modified_duration | double | M |
| underlying_id | string | M |
| lei_of_issuer_if_cm | string | O |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsFX
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| base_iso_currency | string | M |
| quote_iso_currency | string | M |
| delivery_type | string | M |
| maturity_bucket | string | M |
| risk_factor_code_base_currency | string | M |
| risk_factor_code_quote_currency | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsInterestRateInflation
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| curve_type | string | O |
| iso_currency | string | M |
| maturity | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsCredit
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| rating_bracket | string | O |
| iso_currency | string | M |
| maturity_bucket | string | M |
| underlying | string | M |
| underlying_name | string | M |
| lei_of_issuer_if_cm | string | O |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsEnvironmental
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| iso_currency | string | M |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsOtherCommodities
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| sub_product | string | M |
| iso_currency | string | M |
| transaction_type | string | M |
| delivery_type | string | M |
| maturity_bucket | string | M |
| risk_factor_code | string | M |
| sensitivity_type | string | M |
| sensitivity_value | double | M |
| position_gamma | double | O |
| position_vega | double | O |
| position_rho | double | O |
| daily_average | double | M |
| average_open_interest | double | O |
| market_depth_estimate_1 | double | O |
| market_depth_estimate_2 | double | O |
| mpor_days | integer | M |
| reference_date | date | M |

### AccountPositionsEnergySpot
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| account_id | string | M |
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| contract_iso_currency | string | M |
| underlying_iso_currency | string | M |
| delivery_point_eic_code | string | O |
| delivery_point_country_code | string | O |
| delivery_point_name | string | O |
| risk_factor_code | string | M |
| value_of_payment_obligation | double | M |
| reference_date | date | M |

---

## Metadata & Exclusions Tables

### ExcludedPositions
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| product_category | string | M |
| product_type | string | M |
| comments | string | M |
| reference_date | date | M |

### VegaSensitivities
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| product_category | string | M |
| product_class | string | M |
| size_median_vega_position | double | M |
| size_cost_in_volume_points | double | M |
| reference_date | date | M |

### AddOns
| Column | Type | Mandatory |
|--------|------|-----------|
| default_waterfall_code | string | M |
| clearing_member_code | string | M |
| product_category | string | M |
| initial_margin | double | M |
| concentration_add_on | double | M |
| reference_date | date | M |

---

## Liquidation Cost Tables

### LiquidationCostsEnergy
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| product_class | string | M |
| sub_product | string | O |
| contract_iso_currency | string | M |
| underlying_iso_currency | string | M |
| transaction_type | string | O |
| delivery_type | string | O |
| delivery_point_eic_code | string | O |
| delivery_point_country_code | string | O |
| delivery_point_name | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsAgricultural
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| product_class | string | O |
| sub_product | string | O |
| iso_currency | string | O |
| transaction_type | string | O |
| delivery_type | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsMetals
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| product_class | string | O |
| sub_product | string | O |
| contract_iso_currency | string | O |
| underlying_iso_currency | string | O |
| transaction_type | string | O |
| delivery_type | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsFreight
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| product_class | string | M |
| sub_product | string | O |
| contract_iso_currency | string | O |
| underlying_iso_currency | string | O |
| transaction_type | string | O |
| delivery_type | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsEquities
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| market_capitalisation | string | M |
| iso_currency | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsEquityDerivatives
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| market_capitalisation | string | O |
| iso_currency | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsBonds
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | M |
| iso_currency | string | O |
| maturity_date | date | O |
| maturity_bucket | string | M |
| maturity_range | string | O |
| rating_bracket | string | M |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsBondDerivatives
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | M |
| iso_currency | string | O |
| underlying_type | string | O |
| underlying_id | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsFX
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | M |
| base_iso_currency | string | O |
| quote_iso_currency | string | O |
| delivery_type | string | O |
| maturity_bucket | string | O |
| risk_factor_code_base_currency | string | O |
| risk_factor_code_quote_currency | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsInterestRateInflation
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | O |
| curve_type | string | O |
| iso_currency | string | M |
| maturity | string | M |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| reference_sensitivity | double | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsCredit
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | M |
| rating_bracket | string | M |
| iso_currency | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsEnvironmental
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| product_class | string | M |
| sub_product | string | M |
| iso_currency | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

### LiquidationCostsOtherCommodities
| Column | Type | Mandatory |
|--------|------|-----------|
| product_category | string | M |
| sub_product | string | O |
| iso_currency | string | O |
| transaction_type | string | O |
| delivery_type | string | O |
| maturity_bucket | string | O |
| risk_factor_code | string | O |
| sensitivity_type | string | M |
| liquidation_costs_percent_daily_average | double | M |
| liquidation_costs_value | double | M |
| reference_date | date | M |

---

**Document generated from**: ccpst_schema.xsd v0.2.4