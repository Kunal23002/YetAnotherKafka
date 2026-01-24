// YetAnotherKafka Dashboard JavaScript

const API_BASE = '/api';
let ws = null;
let reconnectInterval = null;

// Initialize dashboard
document.addEventListener('DOMContentLoaded', () => {
    connectWebSocket();
    loadInitialData();
    
    // Refresh data every 5 seconds as fallback
    setInterval(loadInitialData, 5000);
});

// WebSocket Connection
function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    
    ws = new WebSocket(wsUrl);
    
    ws.onopen = () => {
        console.log('WebSocket connected');
        updateConnectionStatus(true);
        
        if (reconnectInterval) {
            clearInterval(reconnectInterval);
            reconnectInterval = null;
        }
    };
    
    ws.onmessage = (event) => {
        const data = JSON.parse(event.data);
        handleWebSocketMessage(data);
    };
    
    ws.onerror = (error) => {
        console.error('WebSocket error:', error);
    };
    
    ws.onclose = () => {
        console.log('WebSocket disconnected');
        updateConnectionStatus(false);
        
        // Attempt to reconnect
        if (!reconnectInterval) {
            reconnectInterval = setInterval(() => {
                console.log('Attempting to reconnect...');
                connectWebSocket();
            }, 5000);
        }
    };
}

function handleWebSocketMessage(data) {
    console.log('WebSocket message:', data);
    
    if (data.type === 'initial_data' || data.type === 'status_update') {
        if (data.containers) {
            renderContainers(data.containers);
        }
        if (data.stats) {
            updateStats(data.stats);
        }
    } else if (data.type === 'container_created') {
        showNotification(`${data.container.type} created for topic: ${data.container.topic}`, 'success');
        loadInitialData();
    } else if (data.type === 'container_stopped') {
        showNotification(`Container ${data.container_id} stopped`, 'info');
        loadInitialData();
    }
}

function updateConnectionStatus(connected) {
    const statusDot = document.querySelector('.status-dot');
    const statusText = document.getElementById('status-text');
    
    if (connected) {
        statusDot.classList.remove('disconnected');
        statusText.textContent = 'Connected';
    } else {
        statusDot.classList.add('disconnected');
        statusText.textContent = 'Disconnected';
    }
}

// Load initial data
async function loadInitialData() {
    try {
        await Promise.all([
            loadContainers(),
            loadTopics(),
            loadStats()
        ]);
    } catch (error) {
        console.error('Error loading data:', error);
    }
}

async function loadContainers() {
    try {
        const response = await fetch(`${API_BASE}/containers`);
        const data = await response.json();
        
        if (data.success) {
            renderContainers(data.containers);
        }
    } catch (error) {
        console.error('Error loading containers:', error);
    }
}

async function loadTopics() {
    try {
        const response = await fetch(`${API_BASE}/topics`);
        const data = await response.json();
        
        if (data.success) {
            renderTopics(data.topics);
        }
    } catch (error) {
        console.error('Error loading topics:', error);
    }
}

async function loadStats() {
    try {
        const response = await fetch(`${API_BASE}/stats`);
        const data = await response.json();
        
        if (data.success) {
            updateStats(data.stats);
        }
    } catch (error) {
        console.error('Error loading stats:', error);
    }
}

// Render functions
function renderContainers(containers) {
    const containersList = document.getElementById('containers-list');
    
    if (!containers || containers.length === 0) {
        containersList.innerHTML = '<p class="empty-state">No active containers</p>';
        return;
    }
    
    containersList.innerHTML = containers.map(container => `
        <div class="container-item ${container.type}">
            <div class="container-info">
                <h4>${container.type.toUpperCase()} - ${container.topic}</h4>
                <p>ID: ${container.container_id}</p>
                ${container.consumer_id ? `<p>Consumer: ${container.consumer_id}</p>` : ''}
                <p>Status: ${container.status}</p>
            </div>
            <div class="container-actions">
                <button class="btn-logs" onclick="showLogs('${container.container_id}')">Logs</button>
                <button class="btn-stop" onclick="stopContainer('${container.container_id}')">Stop</button>
            </div>
        </div>
    `).join('');
}

function renderTopics(topics) {
    const topicsList = document.getElementById('topics-list');
    
    if (!topics || topics.length === 0) {
        topicsList.innerHTML = '<p class="empty-state">No topics yet</p>';
        return;
    }
    
    topicsList.innerHTML = topics.map(topic => `
        <div class="topic-item">
            <div class="topic-name">${topic.name}</div>
            <div class="topic-stats">
                Producers: ${topic.producers} | Consumers: ${topic.consumers}
            </div>
        </div>
    `).join('');
}

function updateStats(stats) {
    document.getElementById('total-containers').textContent = stats.total_containers;
    document.getElementById('producers-count').textContent = stats.producers;
    document.getElementById('consumers-count').textContent = stats.consumers;
    document.getElementById('topics-count').textContent = stats.topics;
}

// Actions
async function createProducer() {
    const topic = document.getElementById('producer-topic').value.trim();
    
    if (!topic) {
        showNotification('Please enter a topic name', 'error');
        return;
    }
    
    try {
        const response = await fetch(`${API_BASE}/producer/create`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                topic: topic,
                interactive: true,
                broker_host: 'broker-1'
            })
        });
        
        const data = await response.json();
        
        if (data.success) {
            showNotification(`Producer created for topic: ${topic}`, 'success');
            document.getElementById('producer-topic').value = '';
            loadInitialData();
        } else {
            showNotification('Failed to create producer', 'error');
        }
    } catch (error) {
        console.error('Error creating producer:', error);
        showNotification('Error creating producer', 'error');
    }
}

async function createConsumer() {
    const topic = document.getElementById('consumer-topic').value.trim();
    const consumerId = document.getElementById('consumer-id').value.trim() || null;
    const fromBeginning = document.getElementById('from-beginning').checked;
    
    if (!topic) {
        showNotification('Please enter a topic name', 'error');
        return;
    }
    
    try {
        const response = await fetch(`${API_BASE}/consumer/create`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                topic: topic,
                consumer_id: consumerId,
                from_beginning: fromBeginning,
                broker_host: 'broker-1'
            })
        });
        
        const data = await response.json();
        
        if (data.success) {
            showNotification(`Consumer created for topic: ${topic}`, 'success');
            document.getElementById('consumer-topic').value = '';
            document.getElementById('consumer-id').value = '';
            document.getElementById('from-beginning').checked = false;
            loadInitialData();
        } else {
            showNotification('Failed to create consumer', 'error');
        }
    } catch (error) {
        console.error('Error creating consumer:', error);
        showNotification('Error creating consumer', 'error');
    }
}

async function stopContainer(containerId) {
    if (!confirm(`Stop container ${containerId}?`)) {
        return;
    }
    
    try {
        const response = await fetch(`${API_BASE}/container/stop`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                container_id: containerId
            })
        });
        
        const data = await response.json();
        
        if (data.success) {
            showNotification(`Container ${containerId} stopped`, 'success');
            loadInitialData();
        } else {
            showNotification('Failed to stop container', 'error');
        }
    } catch (error) {
        console.error('Error stopping container:', error);
        showNotification('Error stopping container', 'error');
    }
}

async function showLogs(containerId) {
    try {
        const response = await fetch(`${API_BASE}/container/${containerId}/logs?tail=50`);
        const data = await response.json();
        
        if (data.success) {
            alert(`Logs for ${containerId}:\n\n${data.logs}`);
        } else {
            showNotification('Failed to get logs', 'error');
        }
    } catch (error) {
        console.error('Error getting logs:', error);
        showNotification('Error getting logs', 'error');
    }
}

// Notification system
function showNotification(message, type = 'info') {
    // Simple notification (you can enhance this with a toast library)
    console.log(`[${type.toUpperCase()}] ${message}`);
    
    // For now, use alert (you can replace with a better notification UI)
    if (type === 'error') {
        alert(`Error: ${message}`);
    }
}
