from faker import Faker
import random
import time
import json
from kafka import KafkaProducer

fake = Faker()
producer = KafkaProducer(bootstrap_servers='localhost:9092')
def generate_transaction():
    order_id = fake.uuid4()
    product_name = random.choice(['Laptop', 'Smartphone', 'Tablet', 'Headphones', 'Smartwatch'])
    quantity = random.randint(1, 6)
    price = random.uniform(200, 50000)
    discount = random.uniform(0, 0.3)  # Discount between 0% and 30%
    amount = price * quantity * (1-discount)
    customer_id = fake.uuid4()
    payment_method = random.choice(['Credit Card', 'Debit Card', 'UPI', 'Cash'])
    payment_date = fake.date_time_this_year().isoformat()
    city = fake.city()
    return {
        'order_id': order_id,
        'product_name': product_name,
        'quantity': quantity,
        'price': price,
        'discount': discount,
        'amount': amount,
        'customer_id': customer_id,
        'payment_method': payment_method,
        'payment_date': payment_date,
        'city': city
    }



if __name__ == "__main__":
    while True:
        transactions = generate_transaction()
        producer.send('transactions', value=json.dumps(transactions).encode('utf-8'))
        producer.flush()
        time.sleep(1) # generates new records every second



