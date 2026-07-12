#given real users and products  fetched from api client file , the escuelja API has no orders endpoint , so this what stands in real transaction data in this pipeline , 
#this file does not talk to network and not to kafka , it only takes lists in and return order dicts out ...abs

import logging
import random
import uuid
from datetime import datetime, timezone

logger=logging.getLogger(__name__)

MIN_QUANTITY= 1
MAX_QUANTITY = 5

MIN_ORDERS_PER_BATCH = 1
MAX_ORDERS_PER_BATCH = 5

def generate_order(users: list, products : list):
    """build an order from one random user and random product 
    """
    if not users or not products : 
        logger.warning("cannot generate order: users or products list is empty")
        return None
    user=random.choice(users)
    product = random.choice(products)
    quantity=random.randint(MIN_QUANTITY,MAX_QUANTITY)  
    unit_price=product.get("price",0)
    total_amount=round(unit_price*quantity,2)

    order= {
          "order_id": str(uuid.uuid4()),
        "user_id": user.get("id"),
        "product_id": product.get("id"),
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "order_timestamp": datetime.now(timezone.utc).isoformat(),
        "status": "completed",
    }
    return order

def generate_orders_batch(users:list, 
products:list,
min_orders: int =MIN_ORDERS_PER_BATCH,
max_orders:int=MAX_ORDERS_PER_BATCH,
) ->list:
    if not users or not products :
        logger.warning("cannot generate order batch : users or products list is empty ")
        return []
    
    # Lined up with the 'if', not inside it
    batch_size = random.randint(min_orders,max_orders)
    orders=[]
    for _ in range(batch_size):
        order= generate_order(users,products)
        if order is not None:
            orders.append(order)
            
    # Lined up with the 'for' loop, so it happens AFTER the loop finishes
    logger.info("generated %d fake orders this cycle ",len(orders))
    return orders


# if __name__ == "__main__":
#     logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
 
#     sample_users = [
#         {"id": 1, "email": "john@mail.com", "name": "Jhon"},
#         {"id": 2, "email": "jane@mail.com", "name": "Jane"},
#     ]
#     sample_products = [
#         {"id": 15, "title": "Classic White Crew Neck T-Shirt", "price": 39},
#         {"id": 22, "title": "Slim Fit Denim Jacket", "price": 89},
#     ]
 
#     batch = generate_orders_batch(sample_users, sample_products)
#     print(f"\nGenerated {len(batch)} orders:\n")
#     for o in batch:
#         print(o)