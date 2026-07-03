"""Create fake customers on the Shopify store via the Admin GraphQL API.

APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_customers.py --count 5
"""

import typer
from _client import run_mutation
from faker import Faker

fake = Faker()

CUSTOMER_CREATE = """
mutation($input: CustomerInput!) {
  customerCreate(input: $input) {
    customer { id firstName lastName email }
    userErrors { field message }
  }
}
"""


def main(count: int = typer.Option(5, help="How many customers to create.")) -> None:
    for _ in range(count):
        first, last = fake.first_name(), fake.last_name()
        email = f"{first}.{last}.{fake.random_int(1, 999999)}@example.com".lower()
        payload = run_mutation(
            CUSTOMER_CREATE,
            {"input": {"firstName": first, "lastName": last, "email": email}},
            "customerCreate",
        )
        print("created customer:", payload["customer"]["email"])


if __name__ == "__main__":
    typer.run(main)
