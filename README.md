# 🍕 Real-Time Food Delivery Tracker

A production-ready, event-driven microservices system built with **Apache Kafka**, **FastAPI**, and **Docker** that simulates real-time food delivery tracking similar to Zomato, Uber Eats, or Swiggy.

## 🎯 Project Purpose

This project demonstrates:
- **Event-driven architecture** using Apache Kafka as the message broker
- **Microservices communication** through asynchronous message passing
- **Real-time data streaming** with live GPS tracking simulation
- **Decoupled services** that can scale independently
- **Production-ready Docker containerization**

## 🏗️ Architecture

┌─────────────┐ ┌──────────────┐ ┌─────────────────┐
│ Order │─────>│ Kafka │<────>│ Restaurant │
│ Service │ │ Broker │ │ Service │
└─────────────┘ └──────────────┘ └─────────────────┘
│ │
│ ▼
│ ┌─────────────────┐
│ │ Delivery │
│ │ Service │
│ └─────────────────┘
│ │
▼ │
┌─────────────────┐ │
│ Notification │<──────────────┘
│ Service │
└─────────────────┘
│
▼
┌─────────────────┐
│ Frontend │
│ Dashboard │
└─────────────────┘



### Kafka Topics

| Topic | Producer | Consumer | Description |
|-------|----------|----------|-------------|
| `order_events` | Order Service | Restaurant Service | New orders placed by customers |
| `restaurant_updates` | Restaurant Service | Delivery Service | Restaurant acceptance/rejection |
| `delivery_tracking` | Delivery Service | Notification Service | Live GPS tracking updates |

### Event Flow

1. **Customer places order** → Order Service publishes to `order_events`
2. **Restaurant receives order** → Processes and publishes to `restaurant_updates`
3. **Delivery partner assigned** → Delivery Service publishes to `delivery_tracking`
4. **Live GPS updates** → Continuous location streaming
5. **Notifications** → Notification Service consumes all topics and logs events

## 🚀 Setup Instructions

### Prerequisites

- Docker Desktop installed
- Docker Compose installed
- 8GB+ RAM recommended

### Quick Start

1. **Clone the repository**

git clone <your-repo-url>
cd kafka-food-delivery


2. **Build and start all services**
docker-compose up --build


3. **Wait for services to start** (approximately 30-60 seconds)

4. **Access the applications**

| Service | URL | Description |
|---------|-----|-------------|
| **Frontend Dashboard** | http://localhost:8080 | Real-time tracking dashboard |
| **Kafdrop (Kafka UI)** | http://localhost:9000 | Monitor Kafka topics |
| **Order Service** | http://localhost:8001 | Create orders API |
| **Restaurant Service** | http://localhost:8002 | Restaurant processing |
| **Delivery Service** | http://localhost:8003 | Delivery tracking |
| **Notification Service** | http://localhost:8004 | Event notifications |

5. **Create test orders**
curl -X POST http://localhost:8001/api/orders/simulate?count=5


## 📊 Example Logs/Output

Once running, you'll see logs like:

order-service | 🛍️ New order created: abc123 | Customer: John Doe | Restaurant: Pizza Palace | Amount: $45.99
restaurant-service | ✅ Restaurant Pizza Palace ACCEPTED order abc123 | Prep time: 25 min
delivery-service | 🚗 Delivery partner Alice assigned to order abc123
delivery-service | 📦 Order abc123 picked up by Alice
delivery-service | 📍 GPS Update - Order abc123: Lat 40.7128, Lon -74.0060 | ETA: 12 min
notification-service | 🔔 LIVE TRACKING | Order abc123 at (40.7128, -74.0060) | ETA: 12 min
delivery-service | ✅ Order abc123 delivered successfully by Alice
notification-service | 🔔 DELIVERED | Order abc123 delivered successfully by Alice


## 🎮 Testing the System

### Method 1: Using the Frontend
1. Open http://localhost:8080
2. Watch real-time updates appear automatically
3. Create orders via the Order Service API

### Method 2: API Testing

Create a single order
curl -X POST http://localhost:8001/api/orders
-H "Content-Type: application/json"
-d '{
"customer_name": "John Doe",
"customer_phone": "+1-555-1234",
"customer_address": "123 Main St",
"restaurant_name": "Pizza Palace",
"items": [
{"name": "Margherita Pizza", "quantity": 2, "price": 12.99}
]
}'

Generate 10 random orders
curl -X POST http://localhost:8001/api/orders/simulate?count=10

View notifications
curl http://localhost:8004/notifications


### Method 3: Kafka UI
1. Open http://localhost:9000 (Kafdrop)
2. View topics: `order_events`, `restaurant_updates`, `delivery_tracking`
3. Inspect messages in real-time

## 🛠️ Technology Stack

- **Message Broker:** Apache Kafka 7.5.0
- **API Framework:** FastAPI 0.104.1
- **Kafka Client:** confluent-kafka 2.3.0
- **Frontend:** Vanilla JavaScript + CSS
- **Containerization:** Docker + Docker Compose
- **Monitoring:** Kafdrop UI

## 📁 Project Structure

kafka-food-delivery/
├── order_service/ # Producer: Creates orders
├── restaurant_service/ # Consumer + Producer: Accepts/rejects
├── delivery_service/ # Consumer + Producer: GPS tracking
├── notification_service/ # Consumer: Logs all events
├── frontend/ # Real-time dashboard
├── docker-compose.yml # Orchestration
└── README.md


## 🔥 Key Features

✅ **Event-driven architecture** with Kafka topics  
✅ **Asynchronous microservices** communication  
✅ **Real-time GPS simulation** (location updates every 2 seconds)  
✅ **JSON-based messages** for easy debugging  
✅ **Docker containerization** for easy deployment  
✅ **Live dashboard** with auto-refresh  
✅ **Kafka UI** for topic monitoring  
✅ **Enterprise-grade logging** with structured output  
✅ **Health checks** for all services  
✅ **Graceful shutdown** handling  

## 🚦 Stopping the System

Stop all services
docker-compose down

Stop and remove volumes
docker-compose down -v


## 🎓 Learning Outcomes

This project demonstrates:
- Kafka producer/consumer patterns
- Event sourcing and CQRS concepts
- Microservices decoupling
- Real-time data streaming
- Docker multi-container orchestration
- FastAPI async capabilities

## 📝 Future Enhancements

- Add PostgreSQL/MongoDB for persistent storage
- Implement Kafka Streams for analytics
- Add WebSocket support for push notifications
- Integrate Prometheus + Grafana monitoring
- Implement authentication/authorization
- Add payment processing simulation

## 📄 License

MIT License - Feel free to use for portfolio and learning

## 👨‍💻 Author

Built as a portfolio project demonstrating Apache Kafka event streaming architecture

---

**⭐ Star this repository if you found it helpful!**

🚀 Deployment Commands
Run these commands in the project root directory:

# Build and start all services
docker-compose up --build

# Run in detached mode
docker-compose up -d --build

# View logs
docker-compose logs -f

# Stop services
docker-compose down

# Clean restart
docker-compose down -v && docker-compose up --build
