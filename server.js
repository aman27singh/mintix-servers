const express = require('express');
const redis = require('redis');
const { v4: uuidv4 } = require('uuid');
const path = require('path');
const cors = require('cors');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const port = process.env.PORT || 3000;

// --- Create HTTP and WebSocket Servers ---
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// WebSocket connection handling
wss.on('connection', ws => {
  console.log(`[Port: ${port}] - Admin client connected via WebSocket.`);
  ws.on('close', () => {
    console.log(`[Port: ${port}] - Admin client disconnected.`);
  });
});

// Function to broadcast messages to all connected WebSocket clients
function broadcast(data) {
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(data));
    }
  });
}

// --- Redis Client Setup ---
// Creates a new Redis client.
// We explicitly define the URL to avoid issues with IPv6 vs IPv4 resolution.
const redisClient = redis.createClient({
  url: 'redis://127.0.0.1:6379'
});

redisClient.on('error', (err) => {
  console.error('Redis Client Error', err);
});

// --- Constants ---
const QUEUE_NAME = 'user_queue';
const SLOT_CAPACITY = 1000;

// --- Server State ---
let loadMode = 'dynamic'; // Can be 'dynamic' or 'forced_high'
let isOverloaded = false;

// --- Middleware ---
app.use(cors()); // Enable CORS for all routes
app.use(express.json());
app.use(express.static(path.join(__dirname))); // Serve static files like index.html

// --- Request Logger Middleware ---
// This will log only when a user joins the queue.
app.use((req, res, next) => {
  // Broadcast any incoming request to the admin panel
  broadcast({ type: 'request', port });

  if (req.method === 'POST' && req.path === '/join-queue') {
    console.log(`[Port: ${port}] - ${new Date().toISOString()} - A new user joined the queue.`);
  }
  next();
});

// Serve search.html as the root page
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'search.html'));
});

/**
 * NEW: Admin endpoint to get current status
 */
app.get('/admin/get-status', (req, res) => {
  res.json({ currentMode: loadMode });
});

/**
 * NEW: Admin endpoint to get individual server stats
 */
app.get('/admin/server-stats', async (req, res) => {
  try {
    const queueLength = await redisClient.lLen(QUEUE_NAME);
    res.json({
      port,
      loadMode,
      isOverloaded,
      queueLength
    });
  } catch (err) {
    res.status(500).json({ error: 'Could not fetch server stats.' });
  }
});

/**
 * NEW: Admin endpoint to toggle overload state for a server
 */
app.post('/admin/toggle-overload', (req, res) => {
  isOverloaded = !isOverloaded;
  console.log(`[Port: ${port}] - Admin action: Overload state set to ${isOverloaded}`);
  res.json({ success: true, isOverloaded });
});

/**
 * NEW: Admin endpoint to set the load simulation mode
 */
app.post('/admin/set-load-mode', (req, res) => {
  const { mode } = req.body;
  if (mode === 'dynamic' || mode === 'forced_high') {
    loadMode = mode;
    console.log(`[Port: ${port}] - Admin action: Load mode set to ${loadMode}`);
    res.json({ success: true, currentMode: loadMode });
  } else {
    res.status(400).json({ error: 'Invalid mode specified.' });
  }
});

/**
 * NEW: Admin endpoint to add dummy users to the queue
 */
app.post('/admin/add-dummy-users', async (req, res) => {
  const { count } = req.body;
  if (!count || count < 1) {
    return res.status(400).json({ error: 'Invalid count specified.' });
  }

  try {
    const userIds = Array.from({ length: count }, () => uuidv4());
    await redisClient.rPush(QUEUE_NAME, userIds);
    const newQueueLength = await redisClient.lLen(QUEUE_NAME);
    console.log(`[Port: ${port}] - Admin action: Added ${count} dummy users. New queue length: ${newQueueLength}`);
    res.json({ success: true, added: count, newQueueLength });
  } catch (err) {
    res.status(500).json({ error: 'Failed to add dummy users.' });
  }
});

/**
 * NEW: Admin endpoint to clear the entire queue
 */
app.post('/admin/clear-queue', async (req, res) => {
  try {
    await redisClient.del(QUEUE_NAME);
    console.log(`[Port: ${port}] - Admin action: Queue cleared.`);
    res.json({ success: true, message: 'Queue cleared.' });
  } catch (err) {
    res.status(500).json({ error: 'Failed to clear queue.' });
  }
});


/**
 * ENDPOINT: /check-load
 * Simulates checking server load based on the current `loadMode`.
 */
app.get('/check-load', async (req, res) => {
  if (loadMode === 'forced_high') {
    console.log(`[Port: ${port}] - Load check: FORCED HIGH. Redirecting user to queue.`);
    return res.json({ status: 'high_load' });
  }

  // Dynamic mode
  try {
    const queueLength = await redisClient.lLen(QUEUE_NAME);
    // If the queue has more than 1000 people, we consider it "high load".
    // This is a more realistic check than the previous random simulation.
    const LOAD_THRESHOLD = 1000; 

    const isHighLoad = queueLength > LOAD_THRESHOLD;

    if (isHighLoad) {
      console.log(`[Port: ${port}] - Load check: HIGH (Queue: ${queueLength}). Redirecting to queue.`);
      res.json({ status: 'high_load' });
    } else {
      console.log(`[Port: ${port}] - Load check: LOW (Queue: ${queueLength}). Proceeding to booking.`);
      res.json({ status: 'low_load' });
    }
  } catch (err) {
    console.error(`[Port: ${port}] - Error checking queue length:`, err);
    // Fallback behavior: If we can't check the load, we'll assume high load to be safe.
    res.status(500).json({ status: 'high_load', error: 'Could not determine server load.' });
  }
});

/**
 * POST /join-queue
 * 
 * Adds a user to the queue and assigns them a slot number.
 */
app.post('/join-queue', async (req, res) => {
  try {
    // --- ARTIFICIAL DELAY FOR OVERLOAD TESTING ---
    if (isOverloaded) {
      console.log(`[Port: ${port}] - OVERLOADED. Starting 30-second delay...`);
      await new Promise(resolve => setTimeout(resolve, 30000));
      console.log(`[Port: ${port}] - Overload delay finished.`);
    }

    // --- ARTIFICIAL DELAY FOR LOAD BALANCER TESTING ---
    // If this is server 1 (on port 3001), wait for a long time to simulate a long task.
    if (port === 3001 && process.env.LONG_DELAY_ENABLED) {
      console.log(`[Port: 3001] - Request received. Starting 60-minute delay...`);
      await new Promise(resolve => setTimeout(resolve, 3600000));
      console.log(`[Port: 3001] - 60-minute delay finished. Processing request.`);
    }
    // --- END OF ARTIFICIAL DELAY ---

    // Generate a unique ID for the user.
    const userId = uuidv4();

    // RPUSH: Add the new user's ID to the end (right side) of the Redis list.
    // The list acts as our queue.
    await redisClient.rPush(QUEUE_NAME, userId);

    // LLEN: Get the total length of the list (total number of users in the queue).
    // This represents the user's position in the queue.
    const userPosition = await redisClient.lLen(QUEUE_NAME);

    // --- Slot Calculation Logic ---
    // Divide the user's position by the slot capacity to determine their slot.
    // Math.ceil() ensures that any fraction results in moving to the next slot.
    // For example, positions 1-1000 are in slot 1, 1001-2000 in slot 2, etc.
    const slotNumber = Math.ceil(userPosition / SLOT_CAPACITY);

    res.json({
      userId: userId,
      slotNumber: slotNumber,
      position: userPosition
    });
  } catch (err) {
    res.status(500).json({ error: 'An error occurred while joining the queue.' });
  }
});

/**
 * GET /check-status
 * 
 * Checks a user's current position and slot number in the queue.
 * Expects a userId in the query parameters (e.g., /check-status?userId=...).
 */
app.get('/check-status', async (req, res) => {
  const { userId } = req.query;

  if (!userId) {
    return res.status(400).json({ error: 'userId is required.' });
  }

  try {
    // LPOS: Find the position of an element (userId) in the list.
    // Redis lists are 0-indexed, so the actual position is the returned index + 1.
    const userPositionIndex = await redisClient.lPos(QUEUE_NAME, userId);

    if (userPositionIndex === null) {
      return res.status(404).json({ error: 'User not found in the queue.' });
    }

    const userPosition = userPositionIndex + 1;

    // --- Slot Calculation Logic ---
    // Recalculate the slot number based on the current position.
    const slotNumber = Math.ceil(userPosition / SLOT_CAPACITY);

    res.json({
      userId: userId,
      position: userPosition,
      slotNumber: slotNumber
    });
  } catch (err) {
    res.status(500).json({ error: 'An error occurred while checking the status.' });
  }
});

// --- Server Initialization ---
(async () => {
  await redisClient.connect();
  server.listen(port, () => {
    console.log(`Server listening on port ${port}`);
  });
})();
