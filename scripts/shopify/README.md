# Shopify test-data scripts

Utility scripts to populate a Shopify dev store with fake **customers**, **products**, and
**orders** via the Admin GraphQL API — useful for exercising the `shopify` pipeline with more than
the store's default generated test data.

They reuse the app's auth (`utils/shopify_auth` — client-credentials token from Secret Manager) and
the `SHOPIFY_STORE_DOMAIN` from the active config, so they hit the same store the pipeline reads.
Requires the app to have the write scopes (`write_customers`, `write_products`, `write_draft_orders`).

## Usage

```bash
APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_customers.py --count 10
APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_products.py  --count 10
APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_orders.py    --count 10
```

- `create_orders.py` creates a draft order with custom line items, then completes it (marks it
  paid) so it appears as a real order, and randomly attaches an existing customer.
- Run against a **dev/test store only** — these write real records.
