"""Build reproducible synthetic MetroMart inputs. Run from repository root."""
import csv, json, random, hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

root = Path('data/input')
root.mkdir(parents=True, exist_ok=True)
for directory in 'data/raw data/quarantine data/curated checkpoints logs outputs config security sql tests dashboard Documentation'.split():
    Path(directory).mkdir(parents=True, exist_ok=True)
rng = random.Random(707)
start = datetime(2026,12,1,tzinfo=timezone.utc)
def stamp(seconds):
    return (start + timedelta(seconds=seconds)).isoformat()
def save(name, fields, rows):
    with (root / (name+'.csv')).open('w',newline='') as f:
        writer = csv.writer(f)
        writer.writerow(fields.split())
        writer.writerows(rows)

save('customer_master','customer_id city customer_segment email',
     ((f'C{i}',rng.choice(['Bengaluru','Hyderabad','Tirupati','Chennai']),rng.choice(['Retail','Premium']),f'customer{i}@example.invalid') for i in range(1,5001)))
orders, payments, deliveries = [], [], []
for i in range(1,25001):
    t = rng.randrange(20*86400)
    q, price, discount = rng.randint(1,5), rng.randint(100,2500), rng.randint(0,50)
    oid = f'O{i}'
    orders.append([oid,f'C{rng.randint(1,5000)}',f'P{rng.randint(1,500)}',rng.choice(['web','Mobile','STORE']),stamp(t),q,price,discount,'CONFIRMED'])
    if i<=24000:
        payments.append([f'PAY{i}',oid if i>10 else f'UNKNOWN{i}',stamp(t+60),q*price-discount+(5 if 10<i<=30 else 0),'SUCCESS',rng.choice(['UPI','CARD'])])
    if i<=20000:
        deliveries.append([f'D{i}',oid,stamp(t+86400),rng.choice(['DELIVERED','IN_TRANSIT']),f'L{rng.randint(1,20)}'])
save('orders_batch','order_id customer_id product_id channel order_timestamp quantity unit_price discount order_status',orders)
save('payments_batch','payment_id order_id payment_timestamp payment_amount payment_status payment_method',payments)
save('delivery_events','event_id order_id event_timestamp delivery_status location_id',deliveries)
def inventory():
    for i in range(8000):
        change = rng.choice([-5,-2,4,10])
        yield f'I{i}',f'P{rng.randint(1,500)}',stamp(rng.randrange(20*86400)),f'L{rng.randint(1,20)}',change,'IN' if change>0 else 'OUT'
save('inventory_events','event_id product_id event_timestamp location_id stock_change event_type',inventory())
with (root/'stream_events.json').open('w') as f:
    for i in range(6000):
        arrival = 21*86400+i*10
        t = arrival-(7200 if i in (3000,5000) else 5)
        n = i//2
        kind = 'payment' if i%2 else 'order'
        payload = {'order_id':f'OS{n}'}
        if i%2:
            payload.update(payment_id=f'PS{n}',payment_timestamp=stamp(t),payment_amount=200,payment_status='SUCCESS',payment_method='UPI')
        else:
            payload.update(customer_id=f'C{n+1}',product_id=f'P{1+n%500}',channel='web',order_timestamp=stamp(t),quantity=2,unit_price=100,discount=0,order_status='CONFIRMED')
        event = dict(event_id=f'S{i}',event_type=kind,event_time=stamp(t),ingestion_time=stamp(arrival),payload=payload)
        print(json.dumps(event),file=f)
expected = dict(orders_batch=25000,payments_batch=24000,inventory_events=8000,delivery_events=20000,customer_master=5000,stream_events=6000)
manifest = {}
for name,count in expected.items():
    path = root/(name+('.json' if name=='stream_events' else '.csv'))
    with path.open() as f:
        if path.suffix=='.csv':
            reader = csv.reader(f)
            next(reader)
            ids = [row[0] for row in reader]
        else:
            ids = [json.loads(line)['event_id'] for line in f]
    assert len(ids)==len(set(ids))==count
    manifest[path.name] = dict(rows=count,sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    print(path.name,count)
Path('config/input_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
print('PASS - 88,000 source rows, unique IDs within each file')
