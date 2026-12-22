# Marts

| Model | Grain | Status |
|---|---|---|
| `fct_orders` | one order | ✅ built: revenue parts, commission, courier cost, approved refunds, `net_contribution_margin`, prep/transit/delivery minutes, `is_late`, `delay_cause`, match flags |
| `fct_courier_shifts` | one shift | next: hours paid, orders delivered, idle hours (coverage gaps) |
| `fct_sessions` | one app session | next: furthest funnel step, promo used |
| `dim_restaurants`, `dim_couriers`, `dim_users`, `dim_date` | | next, once the Supabase columns are confirmed |

Margin assumptions are dbt vars in `dbt_project.yml`.
