"""Create fake products on the Shopify store via the Admin GraphQL API.

APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_products.py --count 5
"""

import random

import typer
from _client import run_mutation
from faker import Faker

fake = Faker()
PRODUCT_TYPES = ["Snowboard", "Ski", "Jacket", "Boots", "Helmet", "Goggles", "Gloves"]

PRODUCT_CREATE = """
mutation($input: ProductInput!) {
  productCreate(input: $input) {
    product { id title status productType }
    userErrors { field message }
  }
}
"""


def main(count: int = typer.Option(5, help="How many products to create.")) -> None:
    for _ in range(count):
        product_type = random.choice(PRODUCT_TYPES)
        title = f"The {fake.word().capitalize()} {product_type}"
        payload = run_mutation(
            PRODUCT_CREATE,
            {"input": {"title": title, "productType": product_type, "vendor": fake.company(), "status": "ACTIVE"}},
            "productCreate",
        )
        print("created product:", payload["product"]["title"])


if __name__ == "__main__":
    typer.run(main)
