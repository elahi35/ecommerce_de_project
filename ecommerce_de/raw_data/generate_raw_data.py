import pandas as pd, random, os
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()
random.seed(42)
NUM_C, NUM_P, NUM_O = 200, 50, 500
TODAY = datetime.today().strftime("%Y%m%d")
OUT   = os.path.dirname(os.path.abspath(__file__))
CATS  = ["Electronics","Clothing","Books","Home","Sports","Beauty"]
STATS = ["pending","confirmed","shipped","delivered","cancelled"]
PAYS  = ["credit_card","debit_card","upi","net_banking","cod"]

# CUSTOMERS
rows = []
for i in range(1, NUM_C+1):
    rows.append({"customer_id":i,"first_name":fake.first_name(),"last_name":fake.last_name(),
        "email":fake.email(),"phone":fake.phone_number()[:15],"city":fake.city(),
        "country":fake.country_code(),"signup_date":fake.date_between(start_date="-3y",end_date="today").isoformat(),
        "is_premium":random.choice([True,False]),
        "age":random.choice([random.randint(18,70),None,-5,200]),
        "email_verified":random.choice(["yes","no","YES","No",None])})
pd.DataFrame(rows).to_csv(f"{OUT}/customers_{TODAY}.csv",index=False)
print(f"customers: {NUM_C} rows")

# PRODUCTS
rows = []
for i in range(1, NUM_P+1):
    rows.append({"product_id":i,"product_name":fake.catch_phrase()[:60],"category":random.choice(CATS),
        "brand":fake.company()[:40],"price":round(random.uniform(10,5000),2),
        "stock_qty":random.randint(0,1000),"weight_kg":round(random.uniform(0.1,20),2),
        "is_active":random.choice([1,1,1,0]),
        "price_currency":random.choice(["INR","inr","Inr",None]),
        "discount_pct":random.choice([0,5,10,15,20,None,-5])})
pd.DataFrame(rows).to_csv(f"{OUT}/products_{TODAY}.csv",index=False)
print(f"products: {NUM_P} rows")

# ORDERS
rows = []
for i in range(1, NUM_O+1):
    odt = fake.date_time_between(start_date="-30d",end_date="now")
    st  = random.choice(STATS)
    rows.append({"order_id":f"ORD-{i:06d}","customer_id":random.randint(1,NUM_C),
        "order_date":odt.isoformat(),"status":st,"payment_method":random.choice(PAYS),
        "shipping_city":fake.city(),"shipping_country":fake.country_code(),
        "total_amount":random.choice([round(random.uniform(50,10000),2),None,-100]),
        "discount_code":random.choice(["SAVE10","FLAT50",None,""," "]),
        "delivery_date":(odt+timedelta(days=random.randint(1,10))).date().isoformat() if st=="delivered" else None})
odf = pd.DataFrame(rows)
odf.to_csv(f"{OUT}/orders_{TODAY}.csv",index=False)
print(f"orders: {NUM_O} rows")

# ORDER ITEMS
rows, iid = [], 1
for _, o in odf.iterrows():
    for _ in range(random.randint(1,5)):
        qty=random.randint(1,10); up=round(random.uniform(10,5000),2)
        rows.append({"item_id":iid,"order_id":o["order_id"],"product_id":random.randint(1,NUM_P),
            "quantity":qty,"unit_price":up,"total_price":round(qty*up,2),
            "discount_applied":random.choice([0.0,0.05,0.10,None])})
        iid+=1
pd.DataFrame(rows).to_csv(f"{OUT}/order_items_{TODAY}.csv",index=False)
print(f"order_items: {len(rows)} rows")
print("Done ->", OUT)