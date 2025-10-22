// Poll for updates every 2 seconds
const UPDATE_INTERVAL = 2000;

async function fetchEvents() {
    try {
        const response = await fetch('/api/events');
        const events = await response.json();
        updateOrdersDisplay(events.orders);
        updateRestaurantDisplay(events.restaurant_updates);
        updateDeliveryDisplay(events.delivery_tracking);
    } catch (error) {
        console.error('Error fetching events:', error);
    }
}

async function fetchStats() {
    try {
        const response = await fetch('/api/stats');
        const stats = await response.json();
        document.getElementById('totalOrders').textContent = stats.total_orders;
        document.getElementById('restaurantUpdates').textContent = stats.total_restaurant_updates;
        document.getElementById('totalDeliveries').textContent = stats.total_deliveries;
        document.getElementById('activeDeliveries').textContent = stats.active_deliveries;
    } catch (error) {
        console.error('Error fetching stats:', error);
    }
}

function updateOrdersDisplay(orders) {
    const container = document.getElementById('ordersContainer');
    container.innerHTML = orders.slice().reverse().map(order => `
        <div class="event-item">
            <h4>Order #${order.order_id.substring(0, 8)}</h4>
            <p><strong>Customer:</strong> ${order.customer_name}</p>
            <p><strong>Restaurant:</strong> ${order.restaurant_name}</p>
            <p><strong>Items:</strong> ${order.items.length} item(s)</p>
            <p><strong>Total:</strong> $${order.total_amount.toFixed(2)}</p>
            <span class="status-badge status-${order.status}">${order.status.toUpperCase()}</span>
            <p class="event-timestamp">${new Date(order.timestamp).toLocaleTimeString()}</p>
        </div>
    `).join('');
}

function updateRestaurantDisplay(updates) {
    const container = document.getElementById('restaurantContainer');
    container.innerHTML = updates.slice().reverse().map(update => `
        <div class="event-item">
            <h4>${update.restaurant_name}</h4>
            <p><strong>Order:</strong> #${update.order_id.substring(0, 8)}</p>
            <p><strong>Status:</strong> ${update.status.toUpperCase()}</p>
            ${update.estimated_prep_time ? `<p><strong>Prep Time:</strong> ${update.estimated_prep_time} min</p>` : ''}
            ${update.rejection_reason ? `<p><strong>Reason:</strong> ${update.rejection_reason}</p>` : ''}
            <span class="status-badge status-${update.status}">${update.status.toUpperCase()}</span>
            <p class="event-timestamp">${new Date(update.timestamp).toLocaleTimeString()}</p>
        </div>
    `).join('');
}

function updateDeliveryDisplay(deliveries) {
    const container = document.getElementById('deliveryContainer');
    container.innerHTML = deliveries.slice().reverse().map(delivery => `
        <div class="event-item">
            <h4>${delivery.delivery_partner_name}</h4>
            <p><strong>Order:</strong> #${delivery.order_id.substring(0, 8)}</p>
            <p><strong>Status:</strong> ${delivery.status.toUpperCase()}</p>
            ${delivery.estimated_delivery_time ? `<p><strong>ETA:</strong> ${delivery.estimated_delivery_time} min</p>` : ''}
            <p><strong>Location:</strong> (${delivery.current_location.latitude.toFixed(4)}, ${delivery.current_location.longitude.toFixed(4)})</p>
            <span class="status-badge status-${delivery.status}">${delivery.status.toUpperCase()}</span>
            <p class="event-timestamp">${new Date(delivery.timestamp).toLocaleTimeString()}</p>
        </div>
    `).join('');
}

// Initial fetch
fetchEvents();
fetchStats();

// Set up polling
setInterval(() => {
    fetchEvents();
    fetchStats();
}, UPDATE_INTERVAL);



let ws = null;

function connectWebSocket() {
    ws = new WebSocket('ws://localhost:8080/ws');

    ws.onopen = function () {
        console.log('✅ WebSocket connected - Real-time push enabled');
    };

    ws.onmessage = function (event) {
        const message = JSON.parse(event.data);
        console.log('📨 Received push notification:', message);

        // Immediately update UI with pushed data
        if (message.type === 'kafka_event') {
            fetchEvents(); // Refresh display
            fetchStats(); // Update stats
        }
    };

    ws.onerror = function (error) {
        console.error('❌ WebSocket error:', error);
    };

    ws.onclose = function () {
        console.log('🔌 WebSocket disconnected - Reconnecting in 3s...');
        setTimeout(connectWebSocket, 3000);
    };
}

// Initialize WebSocket on page load
connectWebSocket();
