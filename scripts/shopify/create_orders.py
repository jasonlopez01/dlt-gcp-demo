"""Create fake completed orders on the Shopify store via the Admin GraphQL API.

Creates a draft order with custom line items, then completes it (marks it paid) so it shows up
as a real order. Randomly attaches an existing customer when available.

    APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_orders.py --count 5
"""

import random

import typer
from _client import graphql, run_mutation
from faker import Faker

fake = Faker()
GEAR = ["Snowboard", "Ski Pass", "Jacket", "Boots", "Helmet", "Goggles", "Gloves", "Wax"]

DRAFT_CREATE = """
mutation($input: DraftOrderInput!) {
  draftOrderCreate(input: $input) {
    draftOrder { id }
    userErrors { field message }
  }
}
"""

DRAFT_COMPLETE = """
mutation($id: ID!) {
  draftOrderComplete(id: $id, paymentPending: false) {
    draftOrder { order { id name displayFinancialStatus } }
    userErrors { field message }
  }
}
"""


def _customer_ids() -> list[str]:
    data = graphql("{ customers(first: 100) { edges { node { id } } } }")
    return [edge["node"]["id"] for edge in data["customers"]["edges"]]


def main(count: int = typer.Option(5, help="How many orders to create.")) -> None:
    customer_ids = _customer_ids()
    for _ in range(count):
        line_items = [
            {
                "title": f"{fake.word().capitalize()} {random.choice(GEAR)}",
                "quantity": random.randint(1, 3),
                "originalUnitPriceWithCurrency": {"amount": f"{random.randint(20, 500)}.00", "currencyCode": "USD"},
            }
            for _ in range(random.randint(1, 3))
        ]
        draft_input: dict = {"lineItems": line_items}
        if customer_ids:
            draft_input["customerId"] = random.choice(customer_ids)

        draft = run_mutation(DRAFT_CREATE, {"input": draft_input}, "draftOrderCreate")
        completed = run_mutation(DRAFT_COMPLETE, {"id": draft["draftOrder"]["id"]}, "draftOrderComplete")
        order = completed["draftOrder"]["order"]
        print("created order:", order["name"], order["displayFinancialStatus"])


if __name__ == "__main__":
    typer.run(main)
