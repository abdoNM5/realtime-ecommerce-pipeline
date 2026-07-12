# main role to talk to teh store api over HTTP and return raw json , no transformation

import requests
import logging

logger=logging.getLogger(__name__) #to log events 

BASE_URL="https://api.escuelajs.co/api/v1"
TIMEOUT_SECONDS=10

def _get(endpoint: str) -> list:
    #endpoint users,products,categories... and return json list
    url=f"{BASE_URL}/{endpoint}"
    try: 
        response = requests.get(url, timeout=TIMEOUT_SECONDS)
        response.raise_for_status() #raise exception if http errors
        return response.json()
    except requests.exceptions.Timeout:
       logger.error("Timed out fetching %s", url)     
    except requests.exceptions.ConnectionError:
       logger.error("Connection error fetching %s (is the API up?)", url)
    except requests.exceptions.HTTPError as e:
        logger.error("HTTP error fetching : %s : %s",url,e)
    except ValueError:
         logger.error("Could not parse JSON response from %s", url)
    return []


def get_products(limit: int = 50, offset: int = 0) -> list:
 
    products = _get(f"products?limit={limit}&offset={offset}")
    logger.info("Fetched %d products", len(products))
    return products
 
 
def get_categories() -> list:
    categories = _get("categories")
    logger.info("Fetched %d categories", len(categories))
    return categories
 
 
def get_users() -> list:
   
    users = _get("users")
    logger.info("Fetched %d users", len(users))
    return users
 
 
# Quick manual test: `python api_client.py` fetches and prints counts
# and a sample record from each endpoint, without needing Kafka running.


# if __name__ == "__main__":
#     logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
 
#     products = get_products()
#     categories = get_categories()
#     users = get_users()
 
#     print(f"\nProducts fetched: {len(products)}")
#     if products:
#         print("Sample product:", products[0])
 
#     print(f"\nCategories fetched: {len(categories)}")
#     if categories:
#         print("Sample category:", categories[0])
 
#     print(f"\nUsers fetched: {len(users)}")
#     if users:
#         print("Sample user:", users[0])