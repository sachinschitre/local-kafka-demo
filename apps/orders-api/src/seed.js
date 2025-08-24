import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'orders-seeder',
  brokers: ['localhost:9094']
});

const producer = kafka.producer();

const sampleOrders = [
  {
    customerId: 'customer001',
    items: [
      { productId: 'coffee001', name: 'Espresso', price: 2.50, quantity: 1 },
      { productId: 'pastry001', name: 'Croissant', price: 2.75, quantity: 1 }
    ],
    paymentMethod: 'credit_card'
  },
  {
    customerId: 'customer002',
    items: [
      { productId: 'coffee002', name: 'Cappuccino', price: 3.50, quantity: 2 },
      { productId: 'pastry002', name: 'Danish', price: 3.25, quantity: 1 }
    ],
    paymentMethod: 'mobile_payment'
  },
  {
    customerId: 'customer003',
    items: [
      { productId: 'coffee003', name: 'Latte', price: 4.00, quantity: 1 },
      { productId: 'pastry003', name: 'Muffin', price: 2.50, quantity: 2 },
      { productId: 'coffee004', name: 'Americano', price: 2.75, quantity: 1 }
    ],
    paymentMethod: 'cash'
  }
];

async function seedOrders() {
  try {
    console.log('🌱 Starting to seed orders...');
    
    await producer.connect();
    console.log('✅ Connected to Kafka');

    for (const orderData of sampleOrders) {
      const orderId = `seed-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
      const total = orderData.items.reduce((sum, item) => sum + (item.price * item.quantity), 0);
      
      const order = {
        orderId,
        customerId: orderData.customerId,
        items: orderData.items,
        paymentMethod: orderData.paymentMethod,
        total,
        timestamp: new Date().toISOString(),
        status: 'pending'
      };

      await producer.send({
        topic: 'orders.v1',
        messages: [
          {
            key: orderId,
            value: JSON.stringify(order),
            headers: {
              eventType: 'order.created',
              version: '1.0',
              source: 'seeder'
            }
          }
        ]
      });

      console.log(`📦 Seeded order: ${orderId} for customer ${orderData.customerId} - Total: $${total.toFixed(2)}`);
    }

    console.log('✅ Successfully seeded all orders');
    
  } catch (error) {
    console.error('❌ Error seeding orders:', error);
  } finally {
    await producer.disconnect();
    console.log('✅ Disconnected from Kafka');
    process.exit(0);
  }
}

// Run the seeder
seedOrders();

