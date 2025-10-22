// Dashboard functionality with WebSocket and real-time updates
let ws = null;
let currentView = 'overview';
let activityFeed = [];

document.addEventListener('DOMContentLoaded', function () {
    // Check authentication
    const token = localStorage.getItem('token');
    const username = localStorage.getItem('username');
    const role = localStorage.getItem('role');

    if (!token) {
        window.location.href = '/login';
        return;
    }

    // Display user info
    document.getElementById('userRole').textContent = `${role} - ${username}`;

    // Initialize
    initializeMenuNavigation();
    initializeWebSocket();
    initializeCreateOrderForm();
    loadDashboardData();

    // Logout
    document.getElementById('logoutBtn').addEventListener('click', function () {
        localStorage.clear();
        window.location.href = '/login';
    });

    // Auto-refresh every 5 seconds
    setInterval(loadDashboardData, 5000);
});

// Menu navigation
function initializeMenuNavigation() {
    const menuItems = document.querySelectorAll('.menu-item');

    menuItems.forEach(item => {
        item.addEventListener('click', function () {
            // Update active menu
            menuItems.forEach(i => i.classList.remove('active'));
            this.classList.add('active');

            // Switch view
            const view = this.dataset.view;
            switchView(view);
        });
    });
}

function switchView(view) {
    currentView = view;

    // Hide all sections
    document.querySelectorAll('.content-section').forEach(section => {
        section.classList.remove('active');
    });

    // Show selected section
    document.getElementById(`${view}-section`).classList.add('active');

    // Load data for specific view
    if (view === 'analytics') {
        loadAnalytics();
    }
}

// WebSocket connection
function initializeWebSocket() {
    ws = new WebSocket('ws://localhost:8080/ws');

    ws.onopen = function () {
        console.log('✅ WebSocket connected');
        updateWSStatus(true);
    };

    ws.onmessage = function (event) {
        const message = JSON.parse(event.data);
        console.log('📨 Received:', message);

        if (message.type === 'kafka_event') {
            handleKafkaEvent(message);
        }
    };

    ws.onerror = function (error) {
        console.error('❌ WebSocket error:', error);
        updateWSStatus(false);
    };

    ws.onclose = function () {
        console.log('🔌 WebSocket disconnected - Reconnecting...');
        updateWSStatus(false);
        setTimeout(initializeWebSocket, 3000);
    };
}

function updateWSStatus(connected) {
    const statusDot = document.querySelector('.status-dot');
    const statusText = document.querySelector('.status-text');

    if (connected) {
        statusDot.style.background = '#4ade80';
        statusText.textContent = 'Connected';
    } else {
        statusDot.style.background = '#ef4444';
        statusText.textContent = 'Disconnected';
    }
}

// Handle Kafka events from WebSocket
function handleKafkaEvent(message) {
    const { topic, data } = message;

    // Add to activity feed
    addActivityFeedItem(topic, data);

    // Refresh data
    loadDashboardData();
}

function addActivityFeedItem(topic, data) {
    const feedContainer = document.getElementById('activityFeed');

    let icon = '📦';
    let text = '';

    if (topic === 'order_events') {
        icon = '🛍️';
        text = `New order from ${data.customer_name} at ${data.restaurant_name} - $${data.total_amount}`;
    } else if (topic === 'restaurant_updates') {
        icon = data.status === 'accepted' ? '✅' : '❌';
        text = `Restaurant ${data.restaurant_name} ${data.status} order`;
    } else if (topic === 'delivery_tracking') {
        icon = '🚗';
        text = `Delivery update: ${data.status} - ETA ${data.estimated_delivery_time} min`;
    }

    const feedItem = document.createElement('div');
    feedItem.className = 'feed-item';
    feedItem.innerHTML = `
        <strong>${icon} ${text}</strong>
        <small style="display: block; color: #999; margin-top: 5px;">
            ${new Date().toLocaleTimeString()}
        </small>
    `;

    feedContainer.insertBefore(feedItem, feedContainer.firstChild);

    // Keep only last 20 items
    while (feedContainer.children.length > 20) {
        feedContainer.removeChild(feedContainer.lastChild);
    }
}

// Load dashboard data
async function loadDashboardData() {
    try {
        const statsResponse = await fetch('http://localhost:8080/api/stats');
        const stats = await statsResponse.json();

        document.getElementById('totalOrders').textContent = stats.total_orders;
        document.getElementById('restaurantUpdates').textContent = stats.total_restaurant_updates;
        document.getElementById('activeDeliveries').textContent = stats.active_deliveries;
        document.getElementById('liveTracking').textContent = stats.active_deliveries;

        // Load events for orders and delivery sections
        const eventsResponse = await fetch('http://localhost:8080/api/events');
        const events = await eventsResponse.json();

        if (currentView === 'orders') {
            displayOrders(events.orders);
        } else if (currentView === 'delivery') {
            displayDeliveries(events.delivery_tracking);
        }
    } catch (error) {
        console.error('Error loading dashboard data:', error);
    }
}

function displayOrders(orders) {
    const container = document.getElementById('ordersContainer');
    container.innerHTML = '';

    orders.slice(-12).reverse().forEach(order => {
        const card = document.createElement('div');
        card.className = 'order-card';
        card.innerHTML = `
            <h4>🛍️ ${order.customer_name}</h4>
            <p><strong>Restaurant:</strong> ${order.restaurant_name}</p>
            <p><strong>Address:</strong> ${order.customer_address}</p>
            <p><strong>Amount:</strong> $${order.total_amount}</p>
            <p><strong>Status:</strong> <span style="color: #667eea">${order.status}</span></p>
            <small>${new Date(order.timestamp).toLocaleString()}</small>
        `;
        container.appendChild(card);
    });
}

function displayDeliveries(deliveries) {
    const container = document.getElementById('deliveryContainer');
    container.innerHTML = '';

    deliveries.slice(-12).reverse().forEach(delivery => {
        const card = document.createElement('div');
        card.className = 'delivery-card';
        const statusColor = delivery.status === 'delivered' ? '#4ade80' : '#667eea';
        card.innerHTML = `
            <h4>🚗 ${delivery.delivery_partner_name}</h4>
            <p><strong>Order ID:</strong> ${delivery.order_id.substring(0, 8)}...</p>
            <p><strong>Status:</strong> <span style="color: ${statusColor}">${delivery.status}</span></p>
            <p><strong>Location:</strong> ${delivery.current_location.latitude.toFixed(4)}, ${delivery.current_location.longitude.toFixed(4)}</p>
            <p><strong>ETA:</strong> ${delivery.estimated_delivery_time} min</p>
            <small>${new Date(delivery.timestamp).toLocaleString()}</small>
        `;
        container.appendChild(card);
    });
}

// Load analytics
async function loadAnalytics() {
    try {
        const response = await fetch('http://localhost:8006/api/analytics');
        const data = await response.json();

        document.getElementById('acceptanceRate').textContent =
            data.summary.acceptance_rate.toFixed(1) + '%';
        document.getElementById('totalRevenue').textContent =
            '$' + data.summary.total_revenue.toFixed(2);
        document.getElementById('avgDeliveryTime').textContent =
            (data.summary.avg_delivery_time || 0) + ' min';

        // Display top restaurants
        displayTopRestaurants(data.restaurant_metrics.orders_per_restaurant);
    } catch (error) {
        console.error('Error loading analytics:', error);
    }
}

function displayTopRestaurants(restaurants) {
    const container = document.getElementById('topRestaurants');
    container.innerHTML = '<h3>Top Restaurants</h3>';

    const sorted = Object.entries(restaurants)
        .sort((a, b) => b[1] - a[1])
        .slice(0, 5);

    sorted.forEach(([name, count], index) => {
        const item = document.createElement('div');
        item.style.cssText = 'padding: 15px; background: white; margin: 10px 0; border-radius: 10px; display: flex; justify-content: space-between;';
        item.innerHTML = `
            <span><strong>#${index + 1}</strong> ${name}</span>
            <span style="color: #667eea; font-weight: bold;">${count} orders</span>
        `;
        container.appendChild(item);
    });
}

// Create Order Form
function initializeCreateOrderForm() {
    const form = document.getElementById('createOrderForm');
    const addItemBtn = document.getElementById('addItemBtn');
    const itemsContainer = document.getElementById('itemsContainer');

    // Add item functionality
    addItemBtn.addEventListener('click', function () {
        const itemDiv = document.createElement('div');
        itemDiv.className = 'form-row';
        itemDiv.style.marginBottom = '15px';
        itemDiv.innerHTML = `
            <div class="form-group">
                <input type="text" placeholder="Item name" class="item-name" required>
            </div>
            <div class="form-group">
                <input type="number" placeholder="Quantity" class="item-quantity" min="1" value="1" required>
            </div>
            <div class="form-group">
                <input type="number" placeholder="Price" class="item-price" step="0.01" required>
            </div>
        `;
        itemsContainer.appendChild(itemDiv);
    });

    // Add first item by default
    addItemBtn.click();

    // Form submission
    form.addEventListener('submit', async function (e) {
        e.preventDefault();

        const items = [];
        const itemRows = itemsContainer.querySelectorAll('.form-row');

        itemRows.forEach(row => {
            items.push({
                name: row.querySelector('.item-name').value,
                quantity: parseInt(row.querySelector('.item-quantity').value),
                price: parseFloat(row.querySelector('.item-price').value)
            });
        });

        const orderData = {
            customer_name: document.getElementById('customerName').value,
            customer_phone: document.getElementById('customerPhone').value,
            customer_address: document.getElementById('customerAddress').value,
            restaurant_name: document.getElementById('restaurant').value,
            items: items
        };

        try {
            const response = await fetch('http://localhost:8001/api/orders', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                },
                body: JSON.stringify(orderData)
            });

            if (response.ok) {
                alert('✅ Order created successfully!');
                form.reset();
                itemsContainer.innerHTML = '';
                addItemBtn.click();
                switchView('orders');
            } else {
                alert('❌ Failed to create order');
            }
        } catch (error) {
            console.error('Error creating order:', error);
            alert('❌ Error creating order');
        }
    });
}
